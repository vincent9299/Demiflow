"""Static checks of graph writes and rename arguments, through the real FlowChecker entry.

A write is the in-graph barrier ``Dataset.write(LanceWriteSpec(...), mode=...)`` consumed by ``run()``. The checker
must agree with the output module's target contract about modes, keep the workspace permission and declared-output
checks independent of the baseline check, name a relocated target, and never execute anything.
"""
import json
from pathlib import Path

import pytest

from demiflow.data.flow_contract import field, scalar, transfer_fields
from demiflow.forge.flow_check import FlowChecker
from demiflow.forge.platform import discover_catalog


@pytest.fixture(scope="module")
def catalog():
    value = discover_catalog(["demiflow.data", "demiflow.lance"])
    assert value["inspection_complete"], value["diagnostics"]
    return value


FIELDS = {"x": field(scalar("int")), "name": field(scalar("str", nullable=True))}
HEAD = (
    "from demiflow import data\n"
    "from demiflow.lance import LanceWriteSpec\n"
    "def run(*, source, target):\n"
    "    rows = data.read_lance(source['uri'], version=source['version'])\n"
)


def inspect(root, catalog, body, *, targets=None, declare=True):
    """Check one Flow whose input and output tables live under root; nothing is created."""
    (root / "flows").mkdir(exist_ok=True)
    (root / "flows/write.py").write_text(HEAD + body)
    source, target = str(root / "source.lance"), str(root / "out.lance")
    tables = {"source": {"uri": source, "version": 5, "fields": FIELDS}}
    if targets is None:
        targets = [target] if declare else []
    report = FlowChecker(root, catalog, tables, targets).inspect(
        "flows/write.py:run", {"source": {"uri": source, "version": 5}, "target": {"uri": target}})
    assert not Path(target).exists() and not Path(source).exists()
    assert report["coverage"]["execution"] == "not_run"
    return report


def rejected(report, rule, detail):
    assert report["status"] == "invalid", report["diagnostics"]
    first = report["diagnostics"][0]
    assert (first["rule"], first["detail"]) == (rule, detail), report["diagnostics"]
    assert first["line"] is not None
    return first


def spec(mode, extra=""):
    return f"LanceWriteSpec(target['uri'], mode='{mode}'{extra})"


def write(mode, target, extra=""):
    return f"    return rows.write({target}, mode='{mode}'{extra}).run()\n"


MATCHING = [
    ("create", ""),
    ("append", ", expected_version=3"),
    ("overwrite", ", expected_version=3"),
    ("merge", ", expected_version=3, on=('x',)"),
]


@pytest.mark.parametrize("mode,extra", MATCHING)
def test_matching_target_and_write_mode_is_checked_and_run_is_the_only_action(tmp_path, catalog, mode, extra):
    report = inspect(tmp_path, catalog, write(mode, spec(mode, extra)))
    assert report["status"] == "checked", report["diagnostics"]
    assert [n["kind"] for n in report["nodes"]] == ["read_table", "declare_lance_write_spec", "write", "run"]
    barrier, run = report["nodes"][2], report["nodes"][3]
    assert barrier["effects"] == ["write_table"] and barrier["result"] == "dataset"
    assert barrier["parameters"]["mode"] == mode and barrier["parameters"]["commit_scope"] == "whole"
    assert report["actions"] == [run["id"]]


@pytest.mark.parametrize("declared,extra,written", [
    ("append", ", expected_version=3", "overwrite"),
    ("overwrite", ", expected_version=3", "append"),
    ("merge", ", expected_version=3, on=('x',)", "append"),
    ("append", ", expected_version=3", "merge"),
    ("create", "", "overwrite"),
])
def test_write_mode_must_equal_the_target_declaration(tmp_path, catalog, declared, extra, written):
    report = inspect(tmp_path, catalog, write(written, spec(declared, extra)))
    first = rejected(report, "FL-09", "Write mode differs from its sealed Lance declaration")
    assert first["category"] == "denied"


def test_default_target_mode_is_append_and_cannot_be_written_as_create(tmp_path, catalog):
    # LanceWriteSpec defaults to append; an outer create must not silently win over it.
    report = inspect(tmp_path, catalog, write("create", "LanceWriteSpec(target['uri'])"))
    rejected(report, "FL-09", "Write mode differs from its sealed Lance declaration")


def test_merge_keeps_the_whole_commit_scope_of_the_target_contract(tmp_path, catalog):
    merge = spec("merge", ", expected_version=3, on=('x',)")
    assert inspect(tmp_path, catalog, write("merge", merge, ", commit_scope='whole'"))["status"] == "checked"
    report = inspect(tmp_path, catalog, write("merge", merge, ", commit_scope='batch'"))
    rejected(report, "FL-09", "Write mode or commit scope is not supported by this target")
    append = spec("append", ", expected_version=3")
    assert inspect(tmp_path, catalog, write("append", append, ", commit_scope='batch'"))["status"] == "checked"


@pytest.mark.parametrize("mode,extra", MATCHING)
def test_valid_mode_and_baseline_do_not_grant_an_undeclared_target(tmp_path, catalog, mode, extra):
    # The same write that is checked above is refused once its target is not a declared output.
    report = inspect(tmp_path, catalog, write(mode, spec(mode, extra)), declare=False)
    first = rejected(report, "FL-09", "Output must be a declared workspace-owned target")
    assert first["category"] == "denied"
    elsewhere = f"LanceWriteSpec('{tmp_path}/elsewhere.lance', mode='{mode}'{extra})"
    report = inspect(tmp_path, catalog, write(mode, elsewhere))
    rejected(report, "FL-09", "Output must be a declared workspace-owned target")
    assert not (tmp_path / "elsewhere.lance").exists()


def test_write_must_match_the_declared_output_mode_and_baseline(tmp_path, catalog):
    target = str(tmp_path / "out.lance")
    declared = {target: {"mode": "append", "expected_version": 3}}
    same = inspect(tmp_path, catalog, write("append", spec("append", ", expected_version=3")), targets=declared)
    assert same["status"] == "checked", same["diagnostics"]
    for mode, extra in [("overwrite", ", expected_version=3"), ("append", ", expected_version=4"),
                        ("merge", ", expected_version=3, on=('x',)")]:
        report = inspect(tmp_path, catalog, write(mode, spec(mode, extra)), targets=declared)
        first = rejected(report, "FL-09", "Graph write differs from its declared mode/baseline")
        assert first["category"] == "denied"
    created = {target: {"mode": "create", "expected_version": None}}
    assert inspect(tmp_path, catalog, write("create", spec("create")), targets=created)["status"] == "checked"
    report = inspect(tmp_path, catalog, write("append", spec("append", ", expected_version=3")), targets=created)
    rejected(report, "FL-09", "Graph write differs from its declared mode/baseline")


@pytest.mark.parametrize("mode,extra", MATCHING[1:])
def test_existing_output_still_requires_a_fixed_baseline(tmp_path, catalog, mode, extra):
    without = extra.replace(", expected_version=3", "")
    report = inspect(tmp_path, catalog, write(mode, spec(mode, without)))
    rejected(report, "FL-09", "Existing-output writes require a fixed expected_version")


@pytest.mark.parametrize("flag", [True, False])
def test_write_has_no_return_receipt_switch(tmp_path, catalog, flag):
    # Confirmation is not optional and not requested per write: the retired switch is refused either way.
    report = inspect(tmp_path, catalog, write("create", spec("create"), f", return_receipt={flag}"))
    first = report["diagnostics"][0]
    assert report["status"] == "invalid" and first["rule"] == "FL-03", report["diagnostics"]
    assert "return_receipt" in first["detail"]


def test_retired_direct_write_action_is_not_a_public_api(tmp_path, catalog):
    report = inspect(tmp_path, catalog, "    return rows.write_lance(target['uri'], mode='create', return_receipt=True)\n")
    first = report["diagnostics"][0]
    assert report["status"] == "incomplete" and (first["rule"], first["category"]) == ("FL-02", "unknown")


def test_run_is_the_explicit_consumer_that_carries_the_write_confirmation(tmp_path, catalog):
    barrier = f"rows.write({spec('create')}, mode='create')"
    unconsumed = inspect(tmp_path, catalog, f"    return {barrier}\n")
    rejected(unconsumed, "FL-04", "Complete flow must declare a native terminal action")
    confirmed = inspect(tmp_path, catalog, (
        f"    result = {barrier}.run()\n"
        "    receipt = next(iter(result.write_receipts.values()))\n"
        "    return receipt\n"))
    assert confirmed["status"] == "checked", confirmed["diagnostics"]
    assert [n["kind"] for n in confirmed["nodes"]] == ["read_table", "declare_lance_write_spec", "write", "run"]
    assert confirmed["actions"] == [confirmed["nodes"][3]["id"]]
    # The confirmation can only be selected from a native run result.
    other = inspect(tmp_path, catalog, (
        f"    result = {barrier}.take(1)\n"
        "    receipt = next(iter(result.write_receipts.values()))\n"
        "    return receipt\n"))
    assert other["status"] != "checked", other


def test_relocated_output_is_named_and_the_declared_location_stays_valid_without_a_mapping(tmp_path, catalog):
    body = write("create", spec("create"))
    assert inspect(tmp_path, catalog, body)["status"] == "checked"
    directory = tmp_path / "_demiflow"
    directory.mkdir()
    (directory / "lance_locations.json").write_text(json.dumps({"version": 1, "tables": {"out.lance": "moved.lance"}}))
    report = inspect(tmp_path, catalog, body)
    first = rejected(report, "FL-09", (
        "Output resolves away from its declared location (a _demiflow/lance_locations.json mapping or a "
        "non-canonical path); declare and write the physical target explicitly"))
    assert first["category"] == "denied"
    assert not (tmp_path / "moved.lance").exists()
    # A target that no declared output resolves to is still the plain permission failure.
    elsewhere = f"LanceWriteSpec('{tmp_path}/elsewhere.lance', mode='create')"
    rejected(inspect(tmp_path, catalog, write("create", elsewhere)), "FL-09",
             "Output must be a declared workspace-owned target")
    # Declaring and writing the physical table explicitly is accepted.
    physical = str(tmp_path / "moved.lance")
    explicit = f"LanceWriteSpec('{physical}', mode='create')"
    accepted = inspect(tmp_path, catalog, write("create", explicit), targets=[physical])
    assert accepted["status"] == "checked", accepted["diagnostics"]
    assert not Path(physical).exists()


def rename(root, catalog, argument):
    return inspect(root, catalog, f"    return rows.rename_columns({argument}).take(1)\n")


@pytest.mark.parametrize("argument,names", [
    ('{"x": "y"}', ["y", "name"]),
    ('{"x": "y", "name": "label"}', ["y", "label"]),
    ('["a", "b"]', ["a", "b"]),
    ('("a", "b")', ["a", "b"]),
])
def test_rename_accepts_a_mapping_or_an_aligned_sequence(tmp_path, catalog, argument, names):
    report = rename(tmp_path, catalog, argument)
    assert report["status"] == "checked", report["diagnostics"]
    renamed = next(n for n in report["nodes"] if n["kind"] == "rename")
    assert list(renamed["fields"]) == names
    # Type and nullability travel with the column.
    assert renamed["fields"][names[0]] == FIELDS["x"] and renamed["fields"][names[1]] == FIELDS["name"]


@pytest.mark.parametrize("argument,detail", [
    ('"x"', "Renamed fields require a mapping or a list of names"),
    ('"name"', "Renamed fields require a mapping or a list of names"),
    ("7", "Renamed fields require a mapping or a list of names"),
    ('""', "Renamed fields must be nonempty"),
    ("{}", "Renamed fields must be nonempty"),
    ("[]", "Renamed fields must be nonempty"),
    ('["only"]', "Renamed column count differs"),
    ('["a", "b", "c"]', "Renamed column count differs"),
    ('{"x": ""}', "Renamed fields must be nonempty strings"),
    ('{"x": 1}', "Renamed fields must be nonempty strings"),
    ('["a", 2]', "Renamed fields must be nonempty strings"),
    ('{"x": "name"}', "Renamed fields collide"),
    ('["same", "same"]', "Renamed fields collide"),
])
def test_rename_argument_errors_are_diagnostics(tmp_path, catalog, argument, detail):
    report = rename(tmp_path, catalog, argument)
    first = report["diagnostics"][0]
    assert report["status"] == "invalid", report["diagnostics"]
    assert first["rule"] == "FL-06" and detail in first["detail"], report["diagnostics"]
    assert [n["kind"] for n in report["nodes"]] == ["read_table"]


def test_rename_unknown_source_column_is_a_diagnostic(tmp_path, catalog):
    report = rename(tmp_path, catalog, '{"missing": "y"}')
    assert report["status"] == "invalid" and "missing" in report["diagnostics"][0]["detail"], report["diagnostics"]


def test_rename_transfer_rejects_a_bare_string_with_a_type_error():
    with pytest.raises(TypeError, match="mapping or a list of names"):
        transfer_fields("rename", dict(FIELDS), {"names": "x"})
    assert list(transfer_fields("rename", dict(FIELDS), {"names": {"x": "y"}})) == ["y", "name"]
    assert list(transfer_fields("rename", dict(FIELDS), {"names": ("a", "b")})) == ["a", "b"]
