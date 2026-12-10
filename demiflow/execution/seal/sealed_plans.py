"""Read and authenticate sealed plans and their published execution bindings.

Reading is engine-neutral: no workbench/forge import, no business Python, no
plan pickle. Every carrier read is run-relative, symlink-refusing, length- and
digest-gated and bounded before the bytes are consumed.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identifier, identity
from demiflow.execution.contracts.errors import require_plan_contract as _require
from demiflow.execution.storage.reading import read_plan_artifact
from demiflow.execution.seal.plan_interpreter import EXECUTION_BINDINGS_SCHEMA, EXECUTION_BINDINGS_SCHEMA_V2, _validate_bindings, _validate_manifest_ref
from demiflow.execution.contracts.errors import PlanContractError
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.artifact import validate_plan_artifact_ref as _validate_artifact_ref
from demiflow.planning.dag import validate_logical_dag, validate_physical_execution_plan

SEALED_PLAN_FACTS_SCHEMA = "demiflow.sealed_plan_facts.v1"
MAX_SEALED_PLAN_BYTES = 4 * 1024 ** 2
MAX_BINDINGS_BYTES = 4 * 1024 ** 2

_F1_KEYS = frozenset({"schema", "run_id", "action_id", "dag_id", "plan_id",
                      "artifact_manifest_ref", "logical_dag_ref", "physical_plan_ref",
                      "sealed_at"})
_SEALED_PLAN_KEY = "-sealed-plan"
_BINDINGS_KEY = "-execution-bindings"





def _check_action_id(action_id):
    try:
        identifier(action_id)
    except (RecoveryContractError, ValueError) as exc:
        raise PlanContractError("invalid_contract", "action_id invalid: " + str(exc))





def _validate_f1(facts, journal, action_id):
    _require(type(facts) is dict and set(facts) == _F1_KEYS,
             "invalid_contract", "sealed plan facts key set is unsupported")
    _require(facts["schema"] == SEALED_PLAN_FACTS_SCHEMA,
             "invalid_contract", "unsupported sealed plan facts schema")
    binding = journal.recovery_identity()
    engine_run_id = binding.get("run_id") if type(binding) is dict else None
    _require(facts["run_id"] == engine_run_id,
             "identity_mismatch", "F1 run_id differs from the journal recovery identity")
    _require(facts["action_id"] == action_id,
             "identity_mismatch", "F1 action_id differs from the requested action")
    for key in ("dag_id", "plan_id"):
        try:
            identifier(facts[key])
        except (RecoveryContractError, ValueError) as exc:
            raise PlanContractError("invalid_contract", key + " invalid: " + str(exc))
    _validate_manifest_ref(facts["artifact_manifest_ref"])
    _validate_artifact_ref(facts["logical_dag_ref"], "logical_dag")
    _validate_artifact_ref(facts["physical_plan_ref"], "physical_plan")
    _require(type(facts["sealed_at"]) in (int, str),
             "invalid_contract", "sealed_at must be an int or string")


def sealed_read_bounds():
    from demiflow.execution.contracts.dataflow import Bounds
    return Bounds(max_nodes=4096, max_edges=8192, max_partitions=4096, max_depth=128,
                    max_control_bytes=MAX_SEALED_PLAN_BYTES, max_row_bytes=1024 * 1024,
                    max_batch_bytes=MAX_SEALED_PLAN_BYTES, max_resident_bytes=MAX_SEALED_PLAN_BYTES,
                    max_spill_bytes=MAX_SEALED_PLAN_BYTES, max_state_bytes=MAX_SEALED_PLAN_BYTES,
                    max_pending_events=4096, max_open_files=256, max_output_rows=1024 * 1024,
                    timeout_ms=60000)





def _caller_read_bounds(bounds):
    """Keep carrier/structure caps while honoring an explicit caller heap."""
    from dataclasses import fields
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.dataflow_codec import _check_bounds
    original = sealed_read_bounds()
    if bounds is None:
        return original
    _check_bounds(bounds)
    return Bounds(**{field.name: (bounds.max_resident_bytes if field.name == 'max_resident_bytes'
        else min(getattr(original, field.name), getattr(bounds, field.name))) for field in fields(Bounds)})


def _load_sealed_v3(directory, action_id, marker, *, _reader=None, _max_carrier_bytes=None, _deadline=None,
                    bounds=None):
    """The native query bundle contains only a read-only physical projection."""
    from demiflow.execution.seal.plan import read_sealed_projection, _validate_seal_marker
    from demiflow.execution.contracts.dataflow_codec import decode_history_reference
    from demiflow.execution.storage.objects import readonly_run_store
    _validate_seal_marker(marker)
    ref = decode_history_reference(marker["physical_ref"], "physical_ref")
    explicit = bounds is not None
    bounds = _caller_read_bounds(bounds)
    budget = None
    if explicit:
        from .read_budget import SealReadBudget
        budget = SealReadBudget(bounds, deadline=_deadline, max_carrier_bytes=_max_carrier_bytes)
        budget.retain(marker)
    store = readonly_run_store(directory, store_id=ref.store_id, bounds=bounds)
    try:
        result = read_sealed_projection(Path(directory), action_id, store=store, bounds=bounds,
            _reader=_reader, _max_carrier_bytes=_max_carrier_bytes, _deadline=_deadline,
            _read_budget=budget)
        return dict(version="v4" if marker["schema"] == "demiflow.dataflow_seal.v4" else "v3", **result)
    finally:
        store.close()


def load_execution_plan(directory, action_id, *, _max_carrier_bytes=None,
                        bounds=None, deadline=None, purpose='execute'):
    """Authenticate the original execution within the caller's remaining bounds.

    Explicit bounds cover journal facts, concurrent decoded plans and nested
    validation workspaces. Deadline is one absolute monotonic cutoff, never
    renewed between carriers. Neither parameter grants execution authority.
    Omitting bounds preserves the original independent reader's limits.
    Purpose is execute or confirmed_results. Both authenticate the original
    bundle; confirmed_results performs no current execution resource admission
    and loads no business callable. Neither purpose grants execution authority.
    """
    from demiflow.execution.seal.plan import (
        load_dataflow, _validate_seal_marker, _validate_load_purpose, _SEAL_KEY,
    )
    from demiflow.execution.contracts.dataflow_codec import decode_history_reference
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    from .read_budget import SealReadBudget
    _validate_load_purpose(purpose)
    _check_action_id(action_id)
    if _max_carrier_bytes is not None and (type(_max_carrier_bytes) is not int or _max_carrier_bytes <= 0):
        raise DataflowError('INVALID_CONTRACT', 'Invalid carrier read budget')
    read_bounds = _caller_read_bounds(bounds)
    budget = None
    # Carrier caps remain independent from the explicitly supplied remaining
    # decoded workspace, which can be smaller or larger than the file cap.
    # Validate even the default caller's explicit deadline before journal I/O.
    checked = SealReadBudget(read_bounds, deadline=deadline, max_carrier_bytes=_max_carrier_bytes)
    if bounds is not None:
        budget = checked
    reader = _ReadonlyJournal(directory, deadline=deadline)
    checked.check()
    facts = (reader.source_binding(action_id + _SEAL_KEY) if budget is None else
             reader.source_binding(action_id + _SEAL_KEY, bounds=budget.remaining_bounds()))
    checked.check()
    if budget is None:
        _validate_seal_marker(facts)
    else:
        budget.retain(facts)
        budget.validate(_validate_seal_marker, facts)
    ref = decode_history_reference(facts['physical_ref'], 'physical_ref')
    store = readonly_run_store(directory, store_id=ref.store_id, bounds=read_bounds)
    try:
        graph, physical, sealed = load_dataflow(Path(directory), action_id, store=store,
            bounds=read_bounds, _reader=reader, _max_carrier_bytes=_max_carrier_bytes,
            _deadline=deadline, _read_budget=budget, purpose=purpose)
        checked.check()
        return dict(facts=facts, graph=graph, physical=physical, sealed=sealed)
    finally:
        store.close()


def load_sealed_plan(directory, action_id, *, version=None, _reader=None, _max_carrier_bytes=None, _deadline=None,
                     bounds=None) -> dict:
    """Read the original F1 sealed plan; readable even without execution bindings.

    The native branch returns an authenticated read-only projection; the v1/v2 F1 path below is preserved byte-for-byte (its
    validation and original digests are never recomputed). ``version='v2'``
    selects the original F1 v1/v2 family for a legacy reader; ``'v3'`` selects
    the native v3 carrier. An explicit selection never falls back or rewrites
    the other format, even when both carriers belong to the same action.
    Explicit bounds account the native reader's concurrent decoded workspace;
    omitting them keeps the original independent reader's limits.
    """
    _check_action_id(action_id)
    if bounds is not None:
        _caller_read_bounds(bounds)  # Validate before any historical journal I/O.
    if version not in (None, 'v2', 'v3', 'v4'):
        raise PlanContractError('invalid_contract', 'Unknown sealed plan version')
    from math import isfinite
    from time import monotonic
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    _require(_max_carrier_bytes is None or
             (type(_max_carrier_bytes) is int and _max_carrier_bytes > 0),
             'invalid_contract', 'Invalid sealed carrier read budget')
    _require(_deadline is None or
             (type(_deadline) in (int, float) and isfinite(_deadline)),
             'invalid_contract', 'Invalid historical read deadline')
    journal = _ReadonlyJournal(directory, deadline=_deadline) if _reader is None else _reader

    def check_read():
        if _deadline is not None and monotonic() >= _deadline:
            raise DataflowError('BUDGET_EXCEEDED', 'Historical read deadline exceeded')
        check = getattr(journal, 'check_read', None)
        if check is not None:
            check()

    def read_fact(method, *args):
        check_read()
        result = method(*args)
        check_read()
        return result

    check_read()
    if not journal.path.is_file():
        raise PlanContractError("missing_plan", "run journal is absent")
    v3_marker = read_fact(journal.source_binding, action_id + "-dataflow-sealed")
    if version != 'v2' and v3_marker is not None:
        _require(type(v3_marker) is dict, 'invalid_contract', 'Native seal must be an object')
        generation = {'demiflow.dataflow_seal.v3': 'v3', 'demiflow.dataflow_seal.v4': 'v4'}.get(v3_marker.get('schema'))
        if generation is None or version is not None and version != generation:
            raise PlanContractError('invalid_contract', 'Requested native seal generation differs')
        return _load_sealed_v3(directory, action_id, v3_marker, _reader=journal,
                               _max_carrier_bytes=_max_carrier_bytes, _deadline=_deadline, bounds=bounds)
    if version in ('v3','v4'):
        raise PlanContractError('missing_plan', 'action has no native sealed plan')
    facts = read_fact(journal.source_binding, action_id + _SEALED_PLAN_KEY)
    if facts is None:
        raise PlanContractError("missing_plan", "action has no sealed plan facts")
    check_read()
    _validate_f1(facts, journal, action_id)
    check_read()
    maximum = MAX_SEALED_PLAN_BYTES
    if _max_carrier_bytes is not None:
        maximum = min(maximum, _max_carrier_bytes)
    logical_dag = read_plan_artifact(directory, facts["logical_dag_ref"],
        max_bytes=maximum, deadline=_deadline, check_read=check_read)
    physical_plan = read_plan_artifact(directory, facts["physical_plan_ref"],
        max_bytes=maximum, deadline=_deadline, check_read=check_read)
    try:
        validate_logical_dag(logical_dag)
        validate_physical_execution_plan(physical_plan)
    except (ValueError, RecoveryContractError) as exc:
        raise PlanContractError("invalid_contract", str(exc))
    _require(facts["dag_id"] == logical_dag["dag_id"],
             "identity_mismatch", "sealed dag_id differs from F1")
    _require(facts["plan_id"] == physical_plan["plan_id"],
             "identity_mismatch", "sealed plan_id differs from F1")
    _require(logical_dag["action_id"] == action_id,
             "identity_mismatch", "sealed dag action_id differs from F1")
    _require(physical_plan["logical_dag_ref"] == {
        "dag_id": logical_dag["dag_id"], "sha256": identity(logical_dag)},
        "identity_mismatch", "physical logical_dag_ref does not bind the sealed dag")
    _require(physical_plan["artifact_manifest_ref"] == facts["artifact_manifest_ref"],
             "identity_mismatch", "physical manifest reference differs from F1")
    check_read()
    return {"facts": facts, "logical_dag": logical_dag, "physical_plan": physical_plan}


def _load_bindings_v3(directory, action_id, sealed_plan):
    """v3 single layout: the sealed identity bridge bound to the same graph/plan.

    Reads only the v3 bridge carrier; v2 driver placement / worker groups are not
    part of this layout and are rejected rather than misread as worker facts.
    """
    from demiflow.execution.storage.reading import read_json_artifact as _store_read_json
    from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields as _ref_json
    graph, physical, sealed = sealed_plan["graph"], sealed_plan["physical"], sealed_plan["sealed"]
    from demiflow.execution.storage.objects import readonly_run_store
    from demiflow.execution.contracts.control_memory import owned_control_memory
    bounds = sealed_read_bounds()
    retained = owned_control_memory(sealed_plan, maximum=bounds.max_resident_bytes)
    store = readonly_run_store(directory, store_id=sealed.physical_ref.store_id, bounds=bounds)
    ref = sealed.identity_bridge_ref
    try:
        doc = _store_read_json(store, ref, max_bytes=MAX_BINDINGS_BYTES, bounds=bounds,
                              resident_bytes=bounds.max_resident_bytes, retained=retained)
    finally:
        store.close()
    _require(doc.get("action_id") == action_id,
             "identity_mismatch", "v3 bindings action_id differs from the sealed plan")
    _require(doc.get("dag_id") == graph.dag_id,
             "identity_mismatch", "v3 bindings dag_id differs from the sealed graph")
    # The v1 identity bridge maps report occurrences to the logical DAG;
    # physical placement is bound by the enclosing sealed manifest and digest.
    # Unavailable v3 bridge documents additionally carry their physical id.
    if doc.get("schema") != "demiflow.identity_bridge.v1":
        _require(doc.get("plan_id") == physical["plan_id"],
                 "identity_mismatch", "v3 bindings plan_id differs from the sealed plan")
    _require("worker_groups" not in doc and "driver" not in doc,
             "unsupported_layout", "v3 bindings must not carry v2 driver/worker placement")
    return {"ref": _ref_json(ref), "document": doc, "version": sealed_plan["version"]}


def load_execution_bindings(directory, action_id, *, sealed_plan) -> dict:
    """Read execution bindings and bind them to the same sealed run/action/dag/plan."""
    _check_action_id(action_id)
    if type(sealed_plan) is dict and sealed_plan.get("version") in ("v3","v4"):
        return _load_bindings_v3(directory, action_id, sealed_plan)
    _require(type(sealed_plan) is dict and set(sealed_plan) == {"facts", "logical_dag", "physical_plan"},
             "invalid_contract", "sealed_plan must be the {facts, logical_dag, physical_plan} bundle")
    facts = sealed_plan["facts"]
    # Historical layout inspection has no authority to recover a hot writer
    # journal. Use the same bounded read-only port as native history queries.
    from demiflow.execution.journal.run_reader import _ReadonlyJournal
    journal = _ReadonlyJournal(directory)
    if not journal.path.is_file():
        raise PlanContractError("missing_bindings", "run journal is absent")
    ref = journal.source_binding(action_id + _BINDINGS_KEY)
    if ref is None:
        raise PlanContractError("missing_bindings", "action has no execution bindings")
    _validate_artifact_ref(ref, "execution bindings")
    doc = read_plan_artifact(directory, ref, max_bytes=MAX_BINDINGS_BYTES,
                             check_read=journal.check_read)
    _require(doc.get("schema") in (EXECUTION_BINDINGS_SCHEMA, EXECUTION_BINDINGS_SCHEMA_V2),
             "invalid_contract", "unsupported execution bindings schema")
    _require(doc.get("run_id") == facts["run_id"],
             "identity_mismatch", "bindings run_id differs from the sealed plan")
    _require(doc.get("action_id") == facts["action_id"] == action_id,
             "identity_mismatch", "bindings action_id differs from the sealed plan")
    _require(doc.get("dag_id") == facts["dag_id"],
             "identity_mismatch", "bindings dag_id differs from the sealed plan")
    _require(doc.get("plan_id") == facts["plan_id"],
             "identity_mismatch", "bindings plan_id differs from the sealed plan")
    _require(doc.get("artifact_manifest_ref") == facts["artifact_manifest_ref"],
             "identity_mismatch", "bindings manifest reference differs from the sealed plan")
    _validate_bindings(doc, sealed_plan["logical_dag"], sealed_plan["physical_plan"],
                       facts["artifact_manifest_ref"])
    return {"ref": ref, "document": doc}
