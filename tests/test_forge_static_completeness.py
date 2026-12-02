"""An operator the checker cannot decide must not hide the wiring behind it.

Operators without declared types (or with a body outside the checked subset) stay legal: the checker records them
as unknown and keeps traversing. Everything that does not depend on their row schema is still checked and still
rejected: targets and permissions, write modes, consumers, unconsumed branches, run-time control flow, argument
binding and the behaviour of later operators. What does depend on the unknown schema is reported as unknown, never
as proven. Only a flow whose wiring was traversed completely may be registered with such unknowns.
"""
import json
from pathlib import Path

import pytest

from demiflow.data.flow_contract import field, normalize_arguments, scalar, transfer_fields
from demiflow.forge.development.check import register_flow
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.pipeline_check import check_project
from demiflow.forge.platform import discover_catalog
from demiflow.forge.project import initialize_project
from demiflow.forge.schema import ForgeError


@pytest.fixture(scope="module")
def catalog():
    value = discover_catalog(["demiflow.data", "demiflow.lance"])
    assert value["inspection_complete"], value["diagnostics"]
    return value


OPERATORS = '''from typing import TypedDict
class Row(TypedDict):
    x: int
def keep(row):
    return row
def loose_predicate(row):
    return True
def typed(row: Row) -> Row:
    return {"x": row["x"] + 1}
def is_big(row: Row) -> bool:
    return row["x"] > 1
def scalar_op(x: int) -> int:
    return x + 1
def reflective(row: Row) -> Row:
    return eval("row")
def looping(row: Row) -> Row:
    while row["x"] > 0:
        row = {"x": row["x"] - 1}
    return row
class Actor:
    def __init__(self, step=1):
        self.step = step
    def __call__(self, row):
        return row
'''
HEAD = (
    "from demiflow import data\n"
    "from demiflow.lance import LanceWriteSpec\n"
    "from operators.rules import keep, loose_predicate, typed, is_big, scalar_op, reflective, looping, Actor\n"
    "def run(*, source, target):\n"
    "    rows = data.read_lance(source['uri'], version=source['version'])\n"
)
WRITE = ".write(LanceWriteSpec(target['uri'], mode='create'), mode='create').run()\n"
UNTYPED = ("OP-03", "incomplete", "Missing or deeply nested public type")


def inspect(root, catalog, body):
    (root / "flows").mkdir(exist_ok=True)
    (root / "operators").mkdir(exist_ok=True)
    (root / "operators/rules.py").write_text(OPERATORS)
    (root / "flows/flow.py").write_text(HEAD + body)
    source, target = str(root / "in.lance"), str(root / "out.lance")
    tables = {"source": {"uri": source, "version": 1, "fields": {"x": field(scalar("int"))}}}
    report = FlowChecker(root, catalog, tables, [target]).inspect(
        "flows/flow.py:run", {"source": {"uri": source, "version": 1}, "target": {"uri": target}})
    assert not Path(target).exists() and report["coverage"]["execution"] == "not_run"
    return report


def facts(report):
    return [(item["rule"], item["status"], item["detail"]) for item in report["diagnostics"]]


def kinds(report):
    return [node["kind"] for node in report["nodes"]]


def unproven(report):
    """The marked nodes as (kind, what is unknown); each must be a node of the reported topology."""
    by_id = {node["id"]: node for node in report["nodes"]}
    marked = report.get("unproven", [])
    assert all(by_id[item["id"]]["kind"] == item["kind"] and item["source"] == "flows/flow.py" and item["line"]
               for item in marked)
    # A node whose row schema is unknown says so itself; every other node keeps derived evidence.
    schema_unknown = {item["id"] for item in marked if item["unknown"] == "schema"}
    assert all((node["schema_evidence"] == "unknown") == (node["id"] in schema_unknown)
               for node in report["nodes"] if node["id"] not in {i["id"] for i in marked if i["unknown"] == "operator"})
    return [(item["kind"], item["unknown"]) for item in marked]


def test_fully_typed_flow_is_unchanged(tmp_path, catalog):
    report = inspect(tmp_path, catalog, "    return rows.map(typed).filter(is_big)" + WRITE)
    assert report["status"] == "checked", report["diagnostics"]
    assert kinds(report) == ["read_table", "map", "filter", "declare_lance_write_spec", "write", "run"]
    assert "unproven" not in report
    assert set(report["coverage"].values()) == {"checked", "not_run"}


@pytest.mark.parametrize("body,topology,marked", [
    ("    return rows.map(keep)" + WRITE,
     ["read_table", "map", "declare_lance_write_spec", "write", "run"],
     [("map", "operator"), ("write", "schema"), ("run", "schema")]),
    ("    return rows.map(keep).map(typed).filter(is_big).take(1)\n",
     ["read_table", "map", "map", "filter", "take"],
     [("map", "operator"), ("map", "schema"), ("filter", "schema"), ("take", "schema")]),
    ("    return rows.map(keep).map(scalar_op, inputs={'x': 'x'}, output='y').take(1)\n",
     ["read_table", "map", "map", "take"],
     [("map", "operator"), ("map", "schema"), ("take", "schema")]),
    ("    return rows.filter(loose_predicate).take(1)\n",
     ["read_table", "filter", "take"], [("filter", "operator"), ("take", "schema")]),
    ("    return rows.map(Actor(2)).take(1)\n",
     ["read_table", "map", "take"], [("map", "operator"), ("take", "schema")]),
    # A field of an unknown row cannot be proven present or absent.
    ("    return rows.map(keep).select_columns(['anything']).take(1)\n",
     ["read_table", "map", "project", "take"],
     [("map", "operator"), ("project", "schema"), ("take", "schema")]),
    # Admissible arguments on unknown rows stay undecided, whatever the row turns out to hold.
    ("    return rows.map(keep).sort('x').drop_columns(['x']).rename_columns({'y': 'z'}).take(1)\n",
     ["read_table", "map", "sort", "drop", "rename", "take"],
     [("map", "operator"), ("sort", "schema"), ("drop", "schema"), ("rename", "schema"), ("take", "schema")]),
    ("    return rows.map(keep).join(rows.map(typed), on='x', how='left').take(1)\n",
     ["read_table", "map", "map", "join", "take"],
     [("map", "operator"), ("join", "schema"), ("take", "schema")]),
    ("    return rows.map(keep, inputs={'x': 'x'}, output='y').take(1)\n",
     ["read_table", "map", "take"], [("map", "operator"), ("take", "schema")]),
])
def test_untyped_operator_is_recorded_and_the_whole_topology_is_reported(tmp_path, catalog, body, topology, marked):
    report = inspect(tmp_path, catalog, body)
    assert report["status"] == "incomplete"
    assert facts(report) == [UNTYPED]
    # The wiring was walked to the end; the operator's ports and the data schema are not proven.
    assert report["coverage"]["wiring"] == "checked"
    assert report["coverage"]["operator_shape"] == report["coverage"]["data_schema"] == "incomplete"
    # The report carries the complete wired topology and marks what is not proven in it.
    assert kinds(report) == topology
    assert report["actions"] == [report["nodes"][-1]["id"]]
    assert {edge["to"] for edge in report["edges"]} == {
        node["id"] for node in report["nodes"][1:] if node["kind"] != "declare_lance_write_spec"}
    assert unproven(report) == marked


@pytest.mark.parametrize("body,rule,detail", [
    ("    return rows.map(keep).write(LanceWriteSpec('/elsewhere/out.lance', mode='create'), mode='create').run()\n",
     "FL-09", "Output must be a declared workspace-owned target"),
    ("    return rows.map(keep).write(LanceWriteSpec(target['uri'], mode='append', expected_version=2), mode='overwrite').run()\n",
     "FL-09", "Write mode differs from its sealed Lance declaration"),
    ("    return rows.map(keep).write(LanceWriteSpec(target['uri'], mode='append'), mode='append').run()\n",
     "FL-09", "Existing-output writes require a fixed expected_version"),
    ("    return rows.map(keep).write(LanceWriteSpec(target['uri'], mode='create'), mode='create', return_receipt=True).run()\n",
     "FL-03", "got an unexpected keyword argument 'return_receipt'"),
    ("    return rows.map(keep)\n", "FL-04", "Complete flow must declare a native terminal action"),
    ("    return rows.map(keep).write(LanceWriteSpec(target['uri'], mode='create'), mode='create')\n",
     "FL-04", "Complete flow must declare a native terminal action"),
    ("    return rows.map(keep).limit(-1).take(1)\n", "FL-03", "limit must be a nonnegative integer"),
    ("    return rows.map(keep).map(reflective).take(1)\n", "OP-06", "Dynamic execution/reflection is forbidden: builtins.eval"),
    ("    return rows.map(keep).map(scalar_op, inputs={'missing': 'x'}, output='y').take(1)\n",
     "OP-02", "scalar_op: inputs bind unknown parameter(s): ['missing']"),
    ("    total = rows.map(keep).count().take_all(max_rows=1, max_bytes=65536)[0]['count']\n"
     "    if total > 0:\n        rows = rows.limit(1)\n    return rows.take(1)\n",
     "FL-07", "Topology condition must be determined by bound configuration"),
    # Argument rules of the native normalizer do not need the row, so they hold on an unknown one ...
    ("    return rows.map(keep).map(scalar_op, inputs={'x': 'x'}, output='y', outputs={'a': 'b'}).take(1)\n",
     "FL-06", "map accepts either output or outputs, not both"),
    ("    return rows.map(keep).map(typed, output='y').take(1)\n",
     "FL-06", "Whole-row map cannot bind output(s) without inputs"),
    ("    return rows.map(keep).join(rows.map(keep), on='x', suffix=3).take(1)\n",
     "FL-06", "join suffix must be a string"),
    ("    return rows.map(keep).join(rows.map(keep), on='x', how='outer').take(1)\n",
     "FL-06", "Invalid join type or key arity"),
    ("    return rows.map(keep).map(scalar_op, inputs={'x': 'x'}, outputs={}).take(1)\n",
     "FL-06", "outputs requires a declared record and a nonempty mapping"),
    # ... and on the untyped operator's own node.
    ("    return rows.map(keep, inputs={'x': 'x'}, output='y', outputs={'a': 'b'}).take(1)\n",
     "FL-06", "map accepts either output or outputs, not both"),
])
def test_known_violations_after_an_untyped_operator_are_still_rejected(tmp_path, catalog, body, rule, detail):
    report = inspect(tmp_path, catalog, body)
    assert report["status"] == "invalid", report["diagnostics"]
    # The decisive finding comes first; the unknown operator stays on record behind it.
    assert facts(report) == [(rule, "invalid", detail), UNTYPED]
    assert report["coverage"]["wiring"] == "invalid"
    # The untyped operator's node is marked unless the violation is on that node itself.
    assert unproven(report)[:1] == ([("map", "operator")] if "map" in kinds(report) else [])


def test_unconsumed_branch_after_an_untyped_operator_is_rejected(tmp_path, catalog):
    report = inspect(tmp_path, catalog, "    spare = rows.map(keep).limit(1)\n    return rows.map(keep)" + WRITE)
    first = report["diagnostics"][0]
    assert report["status"] == "invalid" and first["rule"] == "FL-04", report["diagnostics"]
    assert first["detail"].startswith("Unconsumed Dataset branch(es)")
    assert facts(report)[1:] == [UNTYPED]


def test_unknown_api_after_an_untyped_operator_leaves_the_wiring_untraversed(tmp_path, catalog):
    report = inspect(tmp_path, catalog, "    return rows.map(keep).no_such_method().take(1)\n")
    assert report["status"] == "incomplete"
    assert [item[:2] for item in facts(report)] == [("FL-02", "incomplete"), ("OP-03", "incomplete")]
    assert report["coverage"]["wiring"] == "incomplete"


def test_terminating_runtime_check_stays_legal_after_an_untyped_operator(tmp_path, catalog):
    # count declares its own row, so the check is on a proven integer even though the mapped rows are not.
    counted = inspect(tmp_path, catalog, (
        "    kept = rows.map(keep)\n"
        "    total = kept.count().take_all(max_rows=1, max_bytes=65536)[0]['count']\n"
        "    if total < 1:\n        raise ValueError('empty')\n"
        "    return kept" + WRITE))
    assert counted["status"] == "incomplete" and facts(counted) == [UNTYPED]
    assert counted["coverage"]["wiring"] == "checked"
    assert kinds(counted) == ["read_table", "map", "count", "take_all", "declare_lance_write_spec", "write", "run"]
    assert unproven(counted) == [("map", "operator"), ("write", "schema"), ("run", "schema")]
    assert len(counted["actions"]) == 2
    # A value read out of the unknown rows may still only terminate the run.
    value = inspect(tmp_path, catalog, (
        "    first = rows.map(keep).take_all(max_rows=1, max_bytes=65536)[0]['x']\n"
        "    if first < 1:\n        raise ValueError('small')\n"
        "    return rows.take(1)\n"))
    assert value["status"] == "incomplete" and facts(value) == [UNTYPED]
    assert unproven(value) == [("map", "operator"), ("take_all", "schema")]
    branch = inspect(tmp_path, catalog, (
        "    first = rows.map(keep).take_all(max_rows=1, max_bytes=65536)[0]['x']\n"
        "    if first < 1:\n        rows = rows.limit(1)\n"
        "    return rows.take(1)\n"))
    assert branch["status"] == "invalid" and branch["diagnostics"][0]["rule"] == "FL-07"


def test_declared_ports_with_an_undecided_body_keep_the_schema_proven(tmp_path, catalog):
    body_unknown = ("OP-06", "incomplete", "Unsupported statement: While")
    report = inspect(tmp_path, catalog, "    return rows.map(looping).select_columns(['x']).take(1)\n")
    assert report["status"] == "incomplete" and facts(report) == [body_unknown]
    assert report["coverage"]["wiring"] == "checked"
    assert kinds(report) == ["read_table", "map", "project", "take"]
    assert unproven(report) == [("map", "operator")]
    # The declared ports are known, so a missing field after it is a definite error, not an unknown.
    missing = inspect(tmp_path, catalog, "    return rows.map(looping).select_columns(['absent']).take(1)\n")
    assert missing["status"] == "invalid"
    assert facts(missing) == [("FL-06", "invalid", "Missing field(s): ['absent']"), body_unknown]


def test_violation_before_the_untyped_operator_is_reported_alone(tmp_path, catalog):
    report = inspect(tmp_path, catalog, "    return rows.select_columns(['absent']).map(keep).take(1)\n")
    assert report["status"] == "invalid"
    assert facts(report) == [("FL-06", "invalid", "Missing field(s): ['absent']")]


# ---- project level: the check that gates registration ----------------------------------------------------------

PROJECT_OPERATORS = (
    '__demiflow_operators__ = ["keep"]\n'
    'def keep(row):\n'
    '    """Keep the row.\n\n'
    '    Example:\n'
    '        输入: {"id": 1}\n'
    '        输出: {"id": 1}\n'
    '    """\n'
    '    return row\n'
)


def project(root, body):
    initialize_project(root, name=root.name)
    for name in ("flows", "operators", "configs"):
        (root / name).mkdir(exist_ok=True)
    (root / "operators/ops.py").write_text(PROJECT_OPERATORS, encoding="utf-8")
    (root / "flows/main.py").write_text(
        "from demiflow import data\nfrom operators.ops import keep\ndef run():\n" + body, encoding="utf-8")
    (root / "configs/main.json").write_text("{}\n", encoding="utf-8")
    return root


def test_complete_flow_with_an_untyped_operator_still_registers(tmp_path):
    root = project(tmp_path / "legal", "    return data.from_items([{'id': 1}]).map(keep).count().take(1)\n")
    report = check_project(root, entry="flows/main.py:run", params="configs/main.json")
    assert report["status"] == "passed", report
    assert report["entries"] == [dict(entry="flows/main.py:run", params="configs/main.json", status="checked")]
    register_flow(root, "flows/main.py:run", params="configs/main.json")
    assert "flows/main.py:run" in json.loads((root / "workspace.json").read_text())["entries"]
    assert check_project(root)["status"] == "passed"


@pytest.mark.parametrize("body,rule,text", [
    ("    return data.from_items([{'id': 1}]).map(keep)\n", "FL-04", "Complete flow must declare a native terminal action"),
    ("    return data.from_items([{'id': 1}]).map(keep).count()\n", "FL-04", "Complete flow must declare a native terminal action"),
    ("    rows = data.from_items([{'id': 1}])\n    spare = rows.map(keep).limit(1)\n    return rows.map(keep).take(1)\n",
     "FL-04", "Unconsumed Dataset branch(es)"),
    ("    rows = data.from_items([{'id': 1}])\n"
     "    total = rows.map(keep).count().take_all(max_rows=1, max_bytes=65536)[0]['count']\n"
     "    if total > 0:\n        rows = rows.limit(1)\n    return rows.take(1)\n",
     "FL-07", "Topology condition must be determined by bound configuration"),
    ("    return data.from_items([{'id': 1}]).map(keep).limit(-1).take(1)\n", "FL-03", "limit must be a nonnegative integer"),
    ("    return data.from_items([{'id': 1}]).map(keep).map(keep, inputs={'row': 'id'}, output='y', outputs={'a': 'b'}).take(1)\n",
     "FL-06", "map accepts either output or outputs, not both"),
])
def test_incomplete_or_illegal_wiring_behind_an_untyped_operator_is_not_registered(tmp_path, body, rule, text):
    root = project(tmp_path / "illegal", body)
    report = check_project(root, entry="flows/main.py:run", params="configs/main.json")
    assert report["status"] == "failed" and report["native_flow"]["status"] == "failed", report
    assert report["entries"][0]["status"] == "invalid"
    assert any(item["rule"] == rule and text in item["detail"] for item in report["diagnostics"]), report["diagnostics"]
    with pytest.raises(ForgeError, match="verified native flow"):
        register_flow(root, "flows/main.py:run", params="configs/main.json")
    assert json.loads((root / "workspace.json").read_text())["entries"] == {}


def test_unknown_api_behind_an_untyped_operator_keeps_the_entry_incomplete(tmp_path):
    root = project(tmp_path / "unknown", "    return data.from_items([{'id': 1}]).map(keep).no_such_method().take(1)\n")
    report = check_project(root, entry="flows/main.py:run", params="configs/main.json")
    assert report["status"] == "incomplete" and report["entries"][0]["status"] == "incomplete", report
    with pytest.raises(ForgeError, match="verified native flow"):
        register_flow(root, "flows/main.py:run", params="configs/main.json")


# ---- the argument rules belong to the native normalizer; field transfer applies the same rules ----------------

MAP_DEFAULTS = dict(inputs={"x": "x"}, output=None, outputs=None)


@pytest.mark.parametrize("arguments,detail", [
    (dict(MAP_DEFAULTS, output="y", outputs={"a": "b"}), "map accepts either output or outputs, not both"),
    (dict(MAP_DEFAULTS, output=""), "output must be a nonempty field"),
    (dict(MAP_DEFAULTS, output=3), "output must be a nonempty field"),
    (dict(MAP_DEFAULTS, outputs={}), "outputs requires a declared record and a nonempty mapping"),
    (dict(MAP_DEFAULTS, outputs=["a"]), "outputs requires a declared record and a nonempty mapping"),
    (dict(MAP_DEFAULTS, outputs={"a": ""}), "outputs destination must be a nonempty field"),
    (dict(MAP_DEFAULTS, inputs=None, output="y"), "Whole-row map cannot bind output(s) without inputs"),
    (dict(MAP_DEFAULTS, inputs=None, outputs={"a": "b"}), "Whole-row map cannot bind output(s) without inputs"),
])
def test_map_result_binding_is_refused_by_the_normalizer_and_by_field_transfer_alike(arguments, detail):
    with pytest.raises(ValueError) as normalized:
        normalize_arguments("map", "lazy", arguments)
    assert str(normalized.value) == detail
    record = {**scalar("record"), "fields": {"a": field(scalar("int"))}}
    with pytest.raises(ValueError) as transferred:
        transfer_fields("map", {"x": field(scalar("int"))}, arguments, returns=record)
    assert str(transferred.value) == detail


def test_admissible_map_result_bindings_pass_the_normalizer():
    for arguments in (dict(MAP_DEFAULTS, output="y"), dict(MAP_DEFAULTS, outputs={"a": "b"}),
                      dict(MAP_DEFAULTS), dict(MAP_DEFAULTS, inputs=None)):
        assert normalize_arguments("map", "lazy", arguments)["row_result"] == "mapping"


@pytest.mark.parametrize("extra,detail", [
    (dict(suffix=3), "join suffix must be a string"),
    (dict(chunk_bytes=0), "join chunk_bytes must be positive; it is not a native RSS budget"),
    (dict(how="outer"), "Invalid join type or key arity"),
    (dict(right_on=["a", "b"]), "Invalid join type or key arity"),
])
def test_join_options_are_refused_by_the_normalizer_before_any_field_is_read(extra, detail):
    arguments = {**dict(on="x", right_on=None, how="inner"), **extra}
    with pytest.raises(ValueError) as normalized:
        normalize_arguments("join", "lazy", arguments)
    assert str(normalized.value) == detail
    # Field transfer gives the same refusal even when neither side has the key.
    with pytest.raises(ValueError) as transferred:
        transfer_fields("join", {}, dict(arguments, right_on=arguments["right_on"] or "x"), other={})
    assert str(transferred.value) == detail
    assert normalize_arguments("join", "lazy", dict(on="x", right_on=None, how="left"))["on"] == ["x"]
