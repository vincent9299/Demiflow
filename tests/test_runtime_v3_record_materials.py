"""Native material sidecars on real records, publication and the original GC."""
from demiflow.execution.pipeline.execution_config import ExecutionConfig
from contextlib import nullcontext
from dataclasses import asdict, replace
import hashlib
import json
import time

import pytest

from demiflow import data
from demiflow.execution.contracts import record_codec
from demiflow.execution.contracts.dataflow import ArtifactRef, Record, clone_record
from demiflow.execution.contracts.dataflow_codec import encode_wire
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.kernels import dataflow as kernels
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.storage.gc import _Trace
from demiflow.execution.storage.segments import MATERIAL_RECORDS_MEDIA, RecordBlocks, segment_refs, tree_refs
from demiflow.execution.storage.staging import recover_staging
from test_runtime_v3_artifact_accounting import consumed, store_fixture
from test_runtime_v3_published_gc import collect, put
from test_runtime_v3_real_seams import PreparationOnly


BODY = b"trusted original material"
UNOWNED = b"other settled object, only mentioned in business values"


def digest(body):
    return hashlib.sha256(body).hexdigest()


def record(row, bounds, *, materials=(), position=None):
    return Record(digest(b"id"), position or {}, None, row,
                  record_codec.row_bytes(row, max_bytes=bounds.max_row_bytes), 0,
                  material_refs=materials)


def test_record_document_empty_is_old_bytes_and_typed_materials_round_trip(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        plain = record({"x": 1}, bounds)
        old = record_codec.encode_document(plain, bounds)
        assert old == b'{"eb":41,"p":{"t":"map","v":[["x",{"t":"int","v":1}]]},"r":null,"sp":{},"v":3}'
        assert "material_refs" not in encode_wire(plain, type_name="Record", bounds=bounds).decode()
        saved = put(store, BODY)
        material = clone_record(plain, material_refs=(saved,))
        frame = record_codec.encode_frame(material, bounds, target="p0")
        raw, metadata = record_codec.decode_frame(frame, bounds, finite=True)
        decoded = record_codec.decode_document(raw, record_id=metadata["record_id"],
                                               sequence=metadata["sequence"], bounds=bounds)
        assert json.loads(raw)["v"] == 4 and decoded == material
        assert clone_record(material, inline={"x": 1}).material_refs == (saved,)
        assert record_codec.retained_record_bytes(material, bounds) > record_codec.retained_record_bytes(plain, bounds)
        with pytest.raises(DataflowError, match="versioned record document"):
            encode_wire(material, type_name="Record", bounds=bounds)
        with pytest.raises(DataflowError, match="ArtifactRef"):
            clone_record(plain, material_refs=(asdict(saved),))
        with pytest.raises(DataflowError, match="metadata|control|budget"):
            record_codec.encode_document(material, replace(bounds, max_control_bytes=160))
        forged = json.loads(raw)
        for malformed in ([], [asdict(saved), asdict(saved)], [{**asdict(saved), "owner": "foreign"}]):
            payload = record_codec.canonical_record_json({**forged, "mr": malformed}).encode()
            with pytest.raises(DataflowError):
                record_codec.decode_document(payload, record_id=material.record_id, sequence=0, bounds=bounds)


def test_blocked_consumer_cannot_charge_the_retained_sidecar_to_another_window(tmp_path):
    with store_fixture(tmp_path) as (_, store, port):
        bounds = port._bounds
        plain = record({"x": 1}, bounds)
        refs = tuple(put(store, f"material-{index}".encode()) for index in range(12))
        full = clone_record(plain, material_refs=refs)
        assert record_codec.encode_frame(full, bounds, resident_bytes=128 * 1024)
        held = 122 * 1024
        assert record_codec.encode_frame(plain, bounds, resident_bytes=128 * 1024, retained=held)
        with pytest.raises(DataflowError, match="original resident budget"):
            record_codec.encode_frame(full, bounds, resident_bytes=128 * 1024, retained=held)


def test_older_pin_and_record_only_trace_keep_typed_dependencies(tmp_path):
    with store_fixture(tmp_path) as (run, store, port):
        bounds = port._bounds
        materials = put(store, BODY)
        unowned = put(store, UNOWNED)
        owner = "result-reader"
        old_delivery = put(store, b"legacy queue provenance")
        forged = {"dict": asdict(unowned), "text": json.dumps(asdict(unowned)),
                  "uri": f"artifact://{unowned.store_id}/{unowned.key}"}
        plain = record(forged, bounds, position={"queue_delivery_ref": json.dumps(asdict(old_delivery))})
        offloaded = put(store, record_codec.dumps_row(forged, max_bytes=bounds.max_row_bytes),
                        record_codec.RECORD_MEDIA_TYPE)
        both = RecordBlocks(store, bounds, "p0", check_stop=lambda: None)
        both.append(plain, record_codec.encode_frame(plain, bounds))
        borrowed = clone_record(plain, inline=None, payload_ref=offloaded, encoded_bytes=offloaded.size_bytes,
                                material_refs=(materials,))
        both.append(borrowed, record_codec.encode_frame(borrowed, bounds))
        _, root, _, _ = both.seal_block(both.prepare_blocks()[0])
        both.close()
        store.retain(root, owner=owner)
        assert [ref.media_type for ref in segment_refs(store, root, bounds)] == [MATERIAL_RECORDS_MEDIA]
        rooted_objects = len(list(tree_refs(store, root, bounds))) + 3
        assert run.journal.artifact_owners(root, limit=5)[0] == (owner,)
        recover_staging(port._action, bounds=bounds)
        assert collect(store, port) == {"removed": 1, "bytes": unowned.size_bytes, "blocked": None}
        assert not store.inspect(unowned)
        assert b"".join(store.read(materials, max_bytes=materials.size_bytes)) == BODY
        assert store.inspect(old_delivery)
        store.release(root, owner=owner)
        quota = consumed(run)
        returned = collect(store, port)
        assert returned == {"removed": rooted_objects, "bytes": quota, "blocked": None}
        assert consumed(run) == 0 and not store.inspect(materials)


def build(row):
    return {**row, "emit_trusted": True}


def consume(row):
    time.sleep(0.003)
    return {key: value for key, value in row.items() if key != "emit_trusted"}


def test_batch_output_preserves_distinct_material_inputs(tmp_path, monkeypatch):
    original = kernels._output_record
    produced, outputs = set(), []

    def output(record_id, position, row, sequence, services, **kwargs):
        if row.get("emit_trusted"):
            ref = put(services.store, f"material:{row['i']}".encode())
            produced.add(ref)
            kwargs["material_refs"] = (ref,)
        elif "batch_rows" in row:
            outputs.append(set(kwargs.get("material_refs", ())))
        return original(record_id, position, row, sequence, services, **kwargs)

    def reduce_batch(columns):
        return [{"batch_rows": len(columns["i"])}]

    monkeypatch.setattr(kernels, "_output_record", output)
    with RunContext.start(tmp_path / "run", execution=ExecutionConfig(worker_mode="thread", partitions=1)):
        dataset = data.from_items([{"i": 1}, {"i": 2}]).map(build).map_batches(reduce_batch, batch_size=2)
        assert dataset.take_all(max_rows=8, max_bytes=1024**2) == [{"batch_rows": 2}]
        assert len(produced) == 2 and outputs == [produced]


@pytest.mark.parametrize("corruption", [None, "missing", "digest", "domain"])
def test_normal_sdk_preserves_native_sidecar_through_exchange_and_publication(tmp_path, monkeypatch, corruption):
    original = kernels._output_record
    emitted, downstream = {}, []

    def output(record_id, position, row, sequence, services, **kwargs):
        if row.get("emit_trusted"):
            if not emitted:
                store = services.store
                ref = put(store, BODY)
                orphan = put(store, UNOWNED)
                emitted.update(ref=ref, orphan=orphan, store=store, bounds=services.bounds)
                if corruption == "missing":
                    store._object_path(ref).unlink()
                elif corruption == "digest":
                    store._object_path(ref).write_bytes(b"x" * len(BODY))
            ref = emitted["ref"]
            kwargs["material_refs"] = (replace(ref, store_id="unbound-store") if corruption == "domain" else ref,)
        elif "forged" in row:
            downstream.append(kwargs.get("material_refs"))
        return original(record_id, position, row, sequence, services, **kwargs)

    monkeypatch.setattr(kernels, "_output_record", output)
    run_path = tmp_path / "run"
    failed_run = pytest.raises(PreparationOnly) if corruption else nullcontext()
    with failed_run, RunContext.start(run_path, limits={"timeout_s": 30},
            execution=ExecutionConfig(workers=2, worker_mode="thread", partitions=1)) as run:
        from demiflow.planning.dataflow_policy import resolve_runtime_policy
        policy, _ = resolve_runtime_policy({}, run.limits, provider="local")
        fake = ArtifactRef(digest(UNOWNED), len(UNOWNED), policy.store_id, digest(UNOWNED), "application/octet-stream")
        rows = [{"i": i, "forged": asdict(fake), "fake_json": json.dumps(asdict(fake))} for i in range(3)]
        query = data.from_items(rows).map(build).repartition(2).map(consume)
        action = lambda: query.take_all(max_rows=10, max_bytes=1024**2)
        if corruption:
            with pytest.raises(DataflowError) as failure:
                action()
            assert failure.value.code == 'CORRUPT_ARTIFACT'
            from demiflow.execution.storage.state_artifacts import StateArtifacts
            for entry in run.journal.execution_commits("action-1"):
                if entry["status"] == "acked":
                    state = StateArtifacts(run).read(entry["prepared"]["state"]["dataflow-cut-v3"])
                    from demiflow.execution.contracts.dataflow_codec import decode_wire_document
                    image = decode_wire_document(state['image'], type_name='RecoveryImage', bounds=emitted['bounds'])
                    assert not image.cut.final
            raise PreparationOnly()
        else:
            assert sorted(action(), key=lambda row: row["i"]) == rows
            assert run.journal.execution_commits("action-1")[-1]["status"] == "acked"
            assert downstream and all(refs == (emitted["ref"],) for refs in downstream)
            protected = _Trace(run.journal, emitted["bounds"]).walk()
            assert (emitted["ref"].store_id, emitted["ref"].digest) in protected
            assert (emitted["orphan"].store_id, emitted["orphan"].digest) not in protected
            assert b"".join(emitted["store"].read(emitted["ref"], max_bytes=len(BODY))) == BODY
