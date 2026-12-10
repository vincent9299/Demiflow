"""Independent transport custody on the original staging and object ledger.

The writer purpose protects material from its first publication, including a
deduplicated file. Reusable outputs need both authenticated body release and
producer checkpoint coverage, or physical Worker exit. Retirement does not
confirm consumption, delete bytes or refund P.
"""
from dataclasses import asdict
import json
import math
import time

from ..contracts.dataflow import ArtifactRef, _sha256
from ..contracts.dataflow_errors import DataflowError
from ..contracts.recovery_contract import document, identifier


def authority(journal, db, fence, binding, purpose, *, cleanup=False):
    """Authenticate this live work's original transport staging transaction."""
    if (binding is None or binding[2] is None or set(purpose) != {
            'action_id', 'operator_delivery_id', 'bounds'}):
        raise DataflowError('FENCED', 'Operator transport requires its original Worker work')
    _sha256(purpose['operator_delivery_id'], 'Original independent delivery')
    origin = journal._artifact_worker_origin(db, binding, cleanup=cleanup)
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_operator_checkpoint_plans'").fetchone():
        raise DataflowError('FENCED', 'Independent transport protocol is not active')
    if not db.execute('SELECT 1 FROM runtime_operator_checkpoint_plans WHERE action_id=?',
                      (purpose['action_id'],)).fetchone():
        raise DataflowError('FENCED', 'Transport requires its original independent action')
    actual = json.loads(db.execute('SELECT document FROM runtime_worker_bindings WHERE allocation_id=?',
                                   (binding[0],)).fetchone()[0])
    if (actual['action_id'], actual['fence']) != (purpose['action_id'], fence):
        raise DataflowError('FENCED', 'Transport writer changed its original action or fence')
    if not cleanup and db.execute('SELECT 1 FROM runtime_dataflow_staging '
            'WHERE operator_action_id=? AND operator_delivery_id=? AND worker_origin=? '
            'AND operator_delivery_fence=? AND (operator_writer_retired=1 OR operator_output_stream IS NOT NULL) LIMIT 1',
            (purpose['action_id'], purpose['operator_delivery_id'], origin, fence)).fetchone():
        raise DataflowError('FENCED', 'Original released transport writer cannot reopen')
    return origin


def retire(ledger, reference, *, delivery_id, origin, released=None):
    """Match 11's real body-release receipt to the exact settled staging rows."""
    _sha256(delivery_id, 'Original released delivery')
    if (type(reference) is not ArtifactRef or type(origin) is not tuple or len(origin) != 4
            or type(origin[3]) is not int or not 0 < origin[3] < 2**63):
        raise DataflowError('FENCED', 'Transport retirement needs its original object and work')
    for value in origin[:3]:
        identifier(value)
    from ..contracts.record_codec import RECORD_FRAMES_MEDIA_TYPE
    if reference.media_type != RECORD_FRAMES_MEDIA_TYPE:
        raise DataflowError('FENCED', 'Transport retirement cannot claim unrelated material')
    raw_origin = json.dumps(origin, separators=(',', ':'))
    raw_ref = document(asdict(reference)).decode()
    stream_id = through = None
    if released is not None:
        from ..contracts.transport import validate_transfer_payload
        from ..contracts.operator_routes import input_stream
        from ..contracts.operator_checkpoint import operator_stream_id
        block = validate_transfer_payload(released)
        spec = next((value for value in ledger.physical.exchanges
                     if value.edge_id == released['edge_id']), None)
        edge = next((value for value in ledger.graph.edges if value.edge_id == released['edge_id']), None)
        if (spec is None or edge is None or spec.mode != 'durable_incremental'
                or block.artifact != reference or block.block_id != delivery_id
                or released['delivery_id'] != delivery_id or block.row_count == 0
                or block.row_count != released['last_route_sequence'] - released['first_route_sequence'] + 1
                or released['route_epoch'] != spec.route_epoch):
            raise DataflowError('FENCED', 'Reusable transport changed its original sealed output')
        stream = input_stream(ledger.physical, edge, spec, run_id=ledger.run['run_id'],
            action_id=ledger.action_id, partition=released['target_partition'], bounds=ledger.bounds,
            producer_partition=released['producer_partition'])
        from ..contracts.dataflow_codec import compute_whole_work_id
        if origin[2] != compute_whole_work_id(ledger.action_id, ledger.physical.plan_revision,
                ledger.stages[edge.producer].stage_id, released['producer_partition']):
            raise DataflowError('FENCED', 'Reusable transport changed its original producer work')
        stream_id = operator_stream_id(stream)
        through = released['last_route_sequence'] + 1
    with ledger.journal.execution_guard(ledger.fence) as db:
        ledger._check(db)
        rows = db.execute('SELECT s.reservation_id,s.worker_origin,s.publication,s.operator_delivery_fence,'
            'd.store_id,d.digest,d.bytes FROM runtime_dataflow_staging s '
            'LEFT JOIN runtime_dataflow_settlements d USING(reservation_id) '
            'WHERE s.operator_action_id=? AND s.operator_delivery_id=? AND s.worker_origin=? '
            'AND s.operator_delivery_fence=? ORDER BY s.reservation_id LIMIT 65',
            (ledger.action_id, delivery_id, raw_origin, ledger.fence)).fetchall()
        if not rows or len(rows) > 64 or any(row[1:] != (raw_origin, raw_ref, ledger.fence,
                reference.store_id, reference.digest, reference.size_bytes) for row in rows):
            raise DataflowError('FENCED', 'Release differs from its original settled transport writer')
        retired = 1 if stream_id is None else int(_covered(db, ledger.action_id, stream_id, through))
        db.execute('UPDATE runtime_dataflow_staging SET operator_writer_retired=MAX(operator_writer_retired,?), '
            'operator_output_stream=?,operator_output_through=? '
            'WHERE operator_action_id=? AND operator_delivery_id=? AND worker_origin=? AND operator_delivery_fence=?',
            (retired, stream_id, through, ledger.action_id, delivery_id, raw_origin, ledger.fence))


def _covered(db, action_id, stream_id, through):
    return db.execute('SELECT 1 FROM runtime_operator_outputs WHERE action_id=? AND stream_id=? '
        "AND json_array_length(document,'$.coverage')=1 "
        "AND json_extract(document,'$.coverage[0][0]')=0 "
        "AND json_extract(document,'$.coverage[0][1]')>=?", (action_id, stream_id, through)).fetchone() is not None


def retire_covered(db, *, action_id, stream_id, coverage):
    """Transfer released frame custody after this producer's typed roots exist.

    The original confirmed output index supplies exact dense route coverage.
    This is one local journal update, with no Worker RPC or consumer wait.
    Pending failed deliveries remain protected until their physical exit.
    """
    if len(coverage) == 1 and coverage[0][0] == 0:
        db.execute('UPDATE runtime_dataflow_staging SET operator_writer_retired=1 '
            'WHERE operator_action_id=? AND operator_output_stream=? '
            'AND operator_writer_retired=0 AND operator_output_through<=?',
            (action_id, stream_id, coverage[0][1]))


def retire_exited(ledger, *, deadline):
    """Drain bounded pages after the original host proves this writer's exit.

    A missing host receipt, unsettled staging or expired deadline leaves the
    original material protected. Old ordinary writes receive no inferred purpose.
    """
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise DataflowError('INVALID_CONTRACT', 'Transport cleanup requires its finite deadline')
    from ..hosts.run_state import RunResourceState
    resources = RunResourceState(ledger.journal)
    while True:
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Transport cleanup reached its original deadline')
        with ledger.journal.execution_guard(ledger.fence) as db:
            ledger._check(db, unfinished=False)
            rows = db.execute('SELECT s.reservation_id,s.worker_origin,s.operator_delivery_fence,'
                'd.reservation_id FROM runtime_dataflow_staging s '
                'LEFT JOIN runtime_dataflow_settlements d USING(reservation_id) '
                'WHERE s.operator_action_id=? AND s.operator_delivery_id IS NOT NULL '
                'AND s.operator_writer_retired=0 ORDER BY s.reservation_id LIMIT 32',
                (ledger.action_id,)).fetchall()
            if not rows:
                return
            for reservation, raw, fence, settled in rows:
                allocation, boot, work, epoch = json.loads(raw)
                if settled is None or not resources.confirmed_work_exit(run_id=ledger.run['run_id'],
                        fence=fence, allocation_id=allocation, boot_id=boot, registered_boot=boot, _db=db):
                    raise DataflowError('CAPACITY_PENDING', 'Transport writer still lacks settled staging and physical exit')
                db.execute('UPDATE runtime_dataflow_staging SET operator_writer_retired=1 WHERE reservation_id=?',
                           (reservation,))
