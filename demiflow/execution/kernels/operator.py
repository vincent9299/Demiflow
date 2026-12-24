"""The single concrete Kernel state holder and lifecycle (lane K, K016-K022).

OperatorKernel owns the resolved compute instance, per-input-port fronts, bounded
batch/spool buffers, the output confirmation cursor and the lifecycle. It never
executes in ``__init__``; ``start`` constructs the instance once, ``push``/``finish``
delegate to the unique compute function for the kind, ``snapshot``/``restore``
capture/restore a recovery image (never a live DataFusion session or instance object), and
``close`` releases every owner idempotently while preserving the business error.

Finite-complete ports spool records to bounded durable segments so external
relational/ordering/aggregate kernels can rebuild input after a crash and skip
already-confirmed output. Incremental ports compute per record; batch ports
assemble a bounded batch and flush the remainder on EOI.
"""
from __future__ import annotations
from demiflow.execution.contracts.dataflow import stage_work_buffer_bytes

import asyncio
import pickle
import time
from demiflow.execution.contracts import state_codec
from demiflow.execution.kernels.async_instance import AsyncInstance
from demiflow.execution.kernels.block_partition import preserve_block
from collections.abc import Iterator, Mapping
from typing import Any

from demiflow.execution.contracts.dataflow import (
    AggregateState,
    ArtifactRef,
    CONTROL_INT_MAX,
    KernelSpec,
    Record,
    RuntimeServices,
    thaw_json,
)
from demiflow.execution.contracts.dataflow_kinds import kinds_with, record_call_kinds

from demiflow.execution.kernels.dataflow import KERNEL_KINDS, RECORD_MEDIA_TYPE, _AGGREGATE_KINDS, _cfg, _check_stop, _err, _occurrence, _ORDERING_KINDS, _RELATIONAL_KINDS, _STREAM_GROUP_KINDS, invoke_batch, invoke_unary
from demiflow.execution.contracts.record_codec import input_row_bytes as _input_row_bytes
from demiflow.execution.contracts.record_codec import canonical_record_json as _canonical, record_identity as _hash_id

IMAGE_VERSION = "demiflow-kernel-image-v3"
from ..contracts.operator_kernel_image import PURE_SCHEMA as PURE_IMAGE_VERSION
IMAGE_MEDIA_TYPE = "application/x-demiflow-kernel-image-v3"
_PURE_IMAGE_BOUND = 8192  # Closed identity fields plus at most seven int63 counters.
_SPOOL_OWNER = "kernel-spool"
# Kinds whose kernel constructs and owns a callable instance, and those among
# them whose instance is called with a batch (roles of the kind table).
_INSTANCE_KINDS = kinds_with("instance")
_BATCH_INSTANCE_KINDS = kinds_with("batch_instance")
_RECORD_CALL_KINDS = record_call_kinds()


def _next_control_count(value, label):
    if type(value) is not int or not 0 <= value <= CONTROL_INT_MAX:
        raise _err('CORRUPT_ARTIFACT', 'Invalid engine counter', counter=label)
    if value == CONTROL_INT_MAX:
        raise _err('BUDGET_EXCEEDED', 'Engine counter exceeds int63', counter=label)
    return value + 1


def _pure_image_spec(spec):
    """Sealed ownership/batch facts for kernels without semantic port state."""
    facts, config = spec.configuration.get('execution_contract'), spec.configuration
    return (spec.kind != 'union' and spec.state == 'none' and spec.effect == 'pure' and isinstance(facts, Mapping)
        and facts.get('state_ownership') == 'none' and facts.get('snapshot_mode') == 'none'
        and facts.get('batch_membership') == 'row' and facts.get('instance_scope') == 'work'
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental'
        and (config.get('concurrency') is None or type(config.get('concurrency')) is int and config['concurrency'] == 1)
        and config.get('callable_scope') != 'worker')


def pure_fixed_batch_image(spec):
    """Original untimed business batch, with no semantic state hook or replay reorder."""
    facts, config = spec.configuration.get('execution_contract'), spec.configuration
    return (spec.kind == 'MapBatchesOp' and spec.state == 'none' and spec.effect == 'pure'
        and isinstance(facts, Mapping) and facts.get('state_ownership') == 'none'
        and facts.get('snapshot_mode') == 'none' and facts.get('batch_membership') == 'fixed'
        and facts.get('instance_scope') == 'work'
        and len(spec.inputs) == 1 and spec.inputs[0].requirement == 'incremental'
        and type(config.get('batch_size')) is int and config['batch_size'] > 0
        and (config.get('concurrency') is None or type(config.get('concurrency')) is int and config['concurrency'] == 1)
        and not config.get('flush_interval')
        and config.get('callable_scope') != 'worker' and not config.get('task_batch_rows'))


def _fixed_batch_image_template():
    maximum, text = 2**63 - 1, '\U0010ffff' * 256
    # This is the existing general v3 image, including all partial Records
    # only. No payload, function or live kernel
    # is encoded by this passive query. Empty batch framing is counted here;
    # each Record fragment and its separator is added below.
    image = dict(schema_version=IMAGE_VERSION, kind=text, occurrence_id=text,
        partition_id=text, config_digest='f' * 64, native_work_id='f' * 64, state=None, ports={}, batch=[],
        batch_ordinal=maximum, batch_remaining_ms=None, groups={}, group_base={},
        timer_deadline=None, output_cursor=maximum, call_ordinal=maximum,
        worker_states=None, worker_calls=None, call_slots=[0], inflight_calls=[], aggregate_state=None)
    return image


def _pending_image_template(spec):
    from demiflow.execution.operator_bindings.checkpoint import pending_image_capability
    fact = pending_image_capability(spec)
    if fact is None:
        return None
    image = _fixed_batch_image_template()
    count = fact['concurrent_calls']
    image['call_slots'] = list(range(count))
    captured_calls = count if fact['snapshot_pending'] or spec.state != 'none' else 0
    image['inflight_calls'] = [dict(slot=slot, scope='f' * 64, ordinal=2**63 - 1, emitted=2**63 - 1,
                                  input=()) for slot in range(captured_calls)]
    image['batch_remaining_ms'] = 2**63 - 1
    # A drained state-free owner still records all free slots and a partial
    # batch. Its active calls are never part of a legal captured image.
    return image, fact['input_rows'] * (captured_calls + 1)


def kernel_image_bound(spec: KernelSpec, *, bounds, buffered_record_bytes=None) -> int:
    """The actual format limit, without constructing or inspecting a callable."""
    pending = _pending_image_template(spec)
    if pending is not None and buffered_record_bytes is not None:
        image, members = pending
        return len(state_codec.dumps(image, max_bytes=bounds.max_control_bytes)) + members * (buffered_record_bytes + 1)
    if spec.kind == 'union':
        image = _fixed_batch_image_template()
        image['ports'] = {port.name: dict(refs=[], pending=[], eoi=False, count=0, bytes=0)
                          for port in spec.inputs}
        return len(state_codec.dumps(image, max_bytes=bounds.max_control_bytes))
    if _pure_image_spec(spec):
        return min(_PURE_IMAGE_BOUND, bounds.max_state_bytes)
    if buffered_record_bytes is not None and pure_fixed_batch_image(spec):
        if type(buffered_record_bytes) is not int or buffered_record_bytes <= 0:
            raise _err('INVALID_CONTRACT', 'Batch image needs its complete original Record fragment bound')
        image = _fixed_batch_image_template()
        fixed = len(state_codec.dumps(image, max_bytes=262144))
        # Do not clip a complete partial-batch proof to the state budget. The
        # original planner must then decline optional capture if it cannot fit.
        return fixed + spec.configuration['batch_size'] * (buffered_record_bytes + 1)
    return bounds.max_state_bytes


def measured_finite_capture(spec):
    """Pure ordering images contain only bounded original engine spool data."""
    return (spec.kind in _ORDERING_KINDS and spec.state == 'none' and spec.effect == 'pure'
            and bool(spec.inputs) and all(port.requirement == 'finite_complete' for port in spec.inputs))


def kernel_capture_workspace_bound(spec, *, bounds, buffered_record_bytes, buffered_record_memory_bytes):
    """Original partial-batch v3 encoding peak, including the complete input owners."""
    pending = _pending_image_template(spec)
    if pending is not None:
        image, members = pending
        return state_codec.embedded_records_workspace_bound(image, max_bytes=bounds.max_control_bytes,
            record_count=members, record_bytes=buffered_record_bytes,
            record_memory_bytes=buffered_record_memory_bytes)
    if not pure_fixed_batch_image(spec):
        return 0
    return state_codec.embedded_records_workspace_bound(_fixed_batch_image_template(),
        max_bytes=262144, record_count=spec.configuration['batch_size'],
        record_bytes=buffered_record_bytes, record_memory_bytes=buffered_record_memory_bytes)


_SPOOL_SEGMENT_ROWS = 32


def _segment_rows(services: RuntimeServices) -> int:
    # A maximum-sized row is not a prediction of each row's actual size.
    # The port independently admits encoded bytes before growing the segment.
    return _SPOOL_SEGMENT_ROWS


def kernel_working_bytes(spec: KernelSpec) -> int:
    """Project the kernel's original grant after its fixed resident owners.

    This validates the sealed quantities, not an authorization to increase a
    grant or a claim that the remaining window meets an algorithm's minimum.
    """
    granted = spec.profile.requests.get('memory_bytes')
    costs = tuple(spec.configuration.get(name, 0) for name in
                  ('task_load_bytes', 'instance_resident_bytes'))
    if (type(granted) is not int or not 0 < granted <= CONTROL_INT_MAX
            or any(type(value) is not int or not 0 <= value <= CONTROL_INT_MAX for value in costs)):
        raise _err('INVALID_CONTRACT', 'Kernel requires its original memory grant and fixed resource quantities')
    working = granted - sum(costs)
    if working <= 0:
        raise _err('RESOURCE_INFEASIBLE', 'Fixed kernel owners exhaust the original memory grant')
    return working


def finite_spool_required_bytes(execution_bytes, *, bounds):
    """Fit a declared algorithm beside its original finite spool and codec.

    The existing split keeps half of the post-codec window for execution.
    This conservative inverse preserves that split without growing a grant.
    """
    if type(execution_bytes) is not int or not 0 < execution_bytes < CONTROL_INT_MAX:
        raise _err('INVALID_CONTRACT', 'Finite algorithm needs a positive bounded declaration')
    return 2 * execution_bytes + min(bounds.max_batch_bytes, execution_bytes)


def finite_spool_windows(spec: KernelSpec, *, bounds, memory_bytes: int):
    """Partition one original working grant across finite inputs and execution.

    ``memory_bytes`` excludes the existing task-load and resident-instance
    owners. Each actual finite port receives ``port_bytes``; the two recovery
    ports retain separate reservations because their hook is discovered at
    instance startup. Codec and native state/output execution use the remaining
    named windows. The result allocates no resource and authorizes no spill.
    """
    from types import MappingProxyType
    from demiflow.execution.contracts.dataflow import Bounds
    if (type(spec) is not KernelSpec or type(bounds) is not Bounds
            or type(memory_bytes) is not int or not 0 < memory_bytes <= CONTROL_INT_MAX):
        raise _err('INVALID_CONTRACT', 'Finite spool needs its original positive working grant')
    if len(spec.inputs) > bounds.max_nodes:
        raise _err('BUDGET_EXCEEDED', 'Finite spool port membership exceeds its original bound')
    ports = sum(port.requirement == 'finite_complete' or spec.kind == 'union' for port in spec.inputs)
    available = min(memory_bytes, bounds.max_resident_bytes)
    codec = min(bounds.max_batch_bytes, available // 4)
    retained = (available - codec) // 2
    execution = available - codec - retained
    per_port = retained // (ports + 2)
    if min(codec, execution, per_port) <= 0:
        raise _err('RESOURCE_INFEASIBLE', 'Finite input, codec and execution cannot fit the original grant')
    return MappingProxyType(dict(port_bytes=per_port, recovery_input_bytes=per_port,
        recovery_output_bytes=per_port, codec_bytes=codec, execution_bytes=execution))


def finite_spool_record_bound(*, bounds, policy, payload_bytes: int, block_partition=False) -> int:
    """Complete original state-codec fragment for the proved closed grammar.

    Only the caller's hard payload proof may narrow this passive calculation.
    The input has its original source metadata and no external/native material;
    arbitrary callbacks and hints cannot establish these facts. This is neither
    a runtime byte cap nor the different record_frames representation.
    """
    import json
    from demiflow.execution.contracts.dataflow import Bounds, RuntimePolicy
    from demiflow.execution.contracts.recovery_contract import document
    from demiflow.execution.worker.checkpoint_budget import _closed_record_metadata
    if (type(bounds) is not Bounds or type(policy) is not RuntimePolicy
            or type(payload_bytes) is not int or not 0 < payload_bytes <= bounds.max_row_bytes
            or type(block_partition) is not bool):
        raise _err('INVALID_CONTRACT', 'Finite record proof requires original closed metadata and a hard payload bound')
    metadata = _closed_record_metadata(policy=policy, block_partition=block_partition)
    document_bytes = payload_bytes + len(document(metadata, bounds.max_control_bytes))
    prefix = json.dumps(['record', 'f' * 64, CONTROL_INT_MAX],
                        separators=(',', ':'), ensure_ascii=False).encode()[:-1] + b',"'
    # record_fragment embeds one valid UTF-8 document; only quotes/backslashes
    # gain a byte. Keep the original list envelope as its max_bytes check does.
    return (len(prefix) + 2 * document_bytes + 2
            + len(state_codec.RECORD_LIST_PREFIX) + len(state_codec.RECORD_LIST_SUFFIX))


def finite_spool_input_bound(*, rows: int, record_bytes: int, material_bytes: int,
                            segment_rows: int, bounds) -> int:
    """Passive complete-input proof for original plain, no-material Records.

    The caller proves the closed source grammar and supplies a complete
    retained_record_bytes upper bound in material_bytes, including its shell
    and metadata, and the original complete codec bound in record_bytes.
    Neither a payload bound nor a row-count hint supplies that proof. Native
    blocks, borrowed refs and arbitrary callbacks are outside this first proof.
    Byte boundaries can seal every row even before segment_rows is reached.
    """
    from demiflow.execution.contracts.dataflow import Bounds
    if (type(bounds) is not Bounds or type(rows) is not int or not 0 <= rows <= CONTROL_INT_MAX
            or any(type(value) is not int or not 0 < value <= CONTROL_INT_MAX
                   for value in (record_bytes, material_bytes, segment_rows))
            or record_bytes > bounds.max_batch_bytes):
        raise _err('INVALID_CONTRACT', 'Finite input needs complete original row and material proofs')
    result = 1536 + rows * (material_bytes + 16 + 64)
    if result > CONTROL_INT_MAX:
        raise _err('BUDGET_EXCEEDED', 'Finite input holding exceeds int63')
    return result


def finite_spool_storage_proof(*, rows, record_bytes, material_bytes, segment_rows,
                               memory_bytes, bounds, codec_bytes=None):
    """Prove the existing spool, including complete inputs larger than RAM.

    memory_bytes is the original retained port window (P), not a storage
    permission or the algorithm's E. The result includes the additional
    shared codec peak; the caller compares it with its original P/C windows.
    record_bytes/material_bytes have exactly finite_spool_input_bound's closed
    no-material Record grammar. Unknown grammar is None, never a sampled row.
    Without the codec window, byte/pressure boundaries may seal every row.
    With that original window, hard row maxima prove a minimum fill between
    seals while retaining room for every receipt; averages are never used.

    This query does not enable spill. Execution also needs the original
    kernel's jointly charged storage share, including algorithm scratch.
    """
    from types import MappingProxyType
    from demiflow.execution.contracts.dataflow import Bounds
    from demiflow.execution.contracts.record_codec import metadata_bytes, json_metadata_memory_bound
    if (type(bounds) is not Bounds or type(rows) is not int or not 0 <= rows <= CONTROL_INT_MAX
            or any(type(value) is not int or not 0 < value <= CONTROL_INT_MAX
                   for value in (record_bytes, material_bytes, segment_rows, memory_bytes))):
        return None
    if (record_bytes > bounds.max_batch_bytes or memory_bytes >= bounds.max_resident_bytes
            or codec_bytes is not None and (type(codec_bytes) is not int or codec_bytes <= 0)):
        return None
    complete = finite_spool_input_bound(rows=rows, record_bytes=record_bytes,
        material_bytes=material_bytes, segment_rows=segment_rows, bounds=bounds)
    if complete <= memory_bytes:
        return MappingProxyType(dict(resident_bytes=complete, storage_bytes=0, segment_count=0))
    receipt = metadata_bytes(ArtifactRef('f' * 64, CONTROL_INT_MAX,
        's' * 128, '\U0010ffff' * 1024, IMAGE_MEDIA_TYPE))
    # Every published segment retains its original receipt. A failed put
    # retains the same memory segment and its full receipt reserve.
    segment_rows = min(segment_rows, _SPOOL_SEGMENT_ROWS)
    segment_count = rows
    if codec_bytes is not None:
        # The runtime rotates on row count, projected wire size, and retained
        # pressure. Hard row maxima give a minimum fill at each trigger, not
        # an average. Reserve half P for all receipts; then each pressure
        # flush must have admitted this many rows since its previous flush.
        segment_bytes = min(bounds.max_batch_bytes, max(1, codec_bytes // 8))
        wire_rows = max(1, segment_bytes // (512 + 3 * record_bytes))
        fill = min(segment_rows, wire_rows)
        pressure_rows = (memory_bytes // 2 - 1536 - receipt) // (material_bytes + 80)
        if pressure_rows < 1:
            return None
        segment_count = min(rows, (rows + fill - 1) // fill
            + (rows + pressure_rows - 1) // pressure_rows + 1)
        if 1536 + segment_count * (receipt + 64) > memory_bytes // 2:
            return None
    descriptors = 1536 + segment_count * (receipt + 64)
    if descriptors + material_bytes + 80 + receipt > memory_bytes:
        return None
    count = min(rows, segment_rows)
    segment = min(bounds.max_batch_bytes, count * record_bytes)
    # Complete fragments already include a list envelope per row. This
    # therefore bounds all real segment headers/commas even at one row/segment.
    stable = rows * record_bytes
    # put's original staging reservation is capped by its exact max_bytes.
    # The unpublished segment can coexist with all stable/captured material.
    storage = stable + segment
    codec = max(state_codec.embedded_records_workspace_bound([], max_bytes=bounds.max_batch_bytes,
        record_count=count, record_bytes=record_bytes, record_memory_bytes=material_bytes),
        2 * segment + 128 * count,
        json_metadata_memory_bound(segment) + count * (
            material_bytes + json_metadata_memory_bound(record_bytes) + 512))
    resident = memory_bytes + codec
    if codec_bytes is not None and codec > codec_bytes:
        return None
    if (max(resident, storage) > CONTROL_INT_MAX or resident > bounds.max_resident_bytes
            or storage > bounds.max_spill_bytes):
        return None
    return MappingProxyType(dict(resident_bytes=resident, storage_bytes=storage, segment_count=segment_count))


class _FiniteWindowServices:
    """Narrow one original working grant without copying its service owners."""
    __slots__ = ('_original', 'bounds', 'sealed_bounds', 'measured_workspace')

    def __init__(self, original, maximum):
        from dataclasses import replace
        self._original = original
        self.bounds = replace(original.bounds, max_resident_bytes=maximum)
        self.sealed_bounds = getattr(original, 'sealed_bounds', None) or original.bounds
        self.measured_workspace = True

    def __getattr__(self, name):
        return getattr(self._original, name)


def _resolve_instance(spec: KernelSpec, services: RuntimeServices, *, declaration=None) -> Any:
    key = spec.configuration.get("program")
    if key is None and spec.implementation_ref is not None:
        key = spec.implementation_ref.key
    if key is None:
        raise _err("INVALID_CONTRACT", "callable kernel requires a staged program")
    program = services.programs.get(key)
    if program is None or program.kind not in ("callable", "native"):
        raise _err("INVALID_CONTRACT", "callable program not staged", program=str(key))
    from demiflow.data.plan import CallableSpec
    declaration = program.value if declaration is None else declaration
    if isinstance(declaration, CallableSpec):
        from demiflow.execution.operator_bindings.dataflow_model_factory import instantiate_operator_adapter
        native = instantiate_operator_adapter(declaration, spec, shared=bool(spec.configuration.get('shared_actor')))
        if native is not None:
            return native
        if spec.kind == "BoundMapOp":
            from demiflow.data.plan import BoundMapOp, MapStreamOptions
            op = BoundMapOp(callable=declaration, inputs=dict(spec.configuration["inputs"]),
                            output=spec.configuration.get("output"),
                            outputs=spec.configuration.get("outputs"), stream_options=MapStreamOptions(
                                row_result=spec.configuration.get('row_result'),
                                execution=spec.configuration.get('execution', 'inline'),
                            ))
            return _FieldCallable(op, shared=bool(spec.configuration.get('shared_actor')))
        instance = declaration.target if spec.configuration.get('shared_actor') else declaration.instantiate()
        if declaration.call_args or declaration.call_kwargs:
            return _BoundCallable(instance, declaration.call_args, dict(declaration.call_kwargs))
        return instance
    return declaration


from demiflow.data.plan import BoundCallable


class _FieldCallable(BoundCallable):
    def __init__(self, operation, *, shared=False):
        if not shared:
            super().__init__(operation)
            return
        from demiflow.data.runtime_contract import validator
        self._operation = operation
        self._fn = operation.callable.target
        self._validation = validator(self._fn, operation.callable.runtime_contract)

    def __getattr__(self, name):
        return getattr(self._fn, name)


class _BoundCallable:
    """Keep lifecycle hooks on the actor when binding call-time arguments."""
    def __init__(self, instance, args, kwargs):
        self._instance, self._args, self._kwargs = instance, args, kwargs

    def __call__(self, value):
        return self._instance(value, *self._args, **self._kwargs)

    def __getattr__(self, name):
        return getattr(self._instance, name)


def _run_astart(instance: Any) -> None:
    if isinstance(instance, AsyncInstance):
        instance.start()
        return
    astart = getattr(instance, "astart", None)
    if astart is None:
        return
    result = astart()
    if asyncio.iscoroutine(result):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(result)
        else:
            raise _err("INVALID_CONTRACT", "astart must not nest a running user event loop")


def _close_instance(instance: Any) -> None:
    if instance is None:
        return
    if isinstance(instance, AsyncInstance):
        instance.close()
        return
    aclose = getattr(instance, "aclose", None)
    if aclose is not None:
        result = aclose()
        if asyncio.iscoroutine(result):
            asyncio.run(result)
        return
    close = getattr(instance, "close", None)
    if close is not None:
        close()


class _SpoolHolding:
    """Incremental local Record ownership; native parents survive every alias.

    The interval index contains only the original BufferBlock's cached, proven
    complete native spans. It never walks business bodies or grants transport
    release. Repeated rows update their block count in constant time.
    """
    def __init__(self, bounds, native_workspace=None):
        self.bounds = bounds
        self.native_workspace = native_workspace
        self.native_revision = 0
        self.rows = self.row_bytes = self.block_bytes = self.backing_bytes = 0
        self.blocks = {}
        self.spans = []

    @property
    def physical_size(self):
        return self.size - (self.block_bytes + self.backing_bytes if self.native_workspace is not None else 0)

    def physical_growth(self, size, update):
        """Additional local descriptors; the physical native index admits body/layout."""
        return size - self.size - (update[4] + update[6]
            if self.native_workspace is not None else 0)

    def account_blocks(self, blocks=None, *, actual=False):
        if self.native_workspace is None:
            return
        values = self.blocks if blocks is None else blocks
        # Ordinary rows are already charged by row_bytes. Until this holder
        # actually adopts a native block, an empty native registration adds
        # only metadata and wakeups. A previously registered holder must still
        # publish its empty snapshot to release its last real native body.
        if not values and not self.native_revision:
            return False
        from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot, buffer_block_holding_facts
        snapshot = NativeHoldingSnapshot(self.native_revision + 1, tuple(
            ('block-' + str(key), buffer_block_holding_facts(block))
            for key, (block, _) in values.items()), non_native_retained_bytes=0)
        exceeded = self.native_workspace.account_native(self, snapshot, bounds=self.bounds, actual=actual)
        self.native_revision += 1
        return exceeded

    def clear(self):
        # Called only after the original row roots have really exited.
        self.blocks.clear()
        self.spans.clear()
        self.rows = self.row_bytes = self.block_bytes = self.backing_bytes = 0
        self.account_blocks()

    def __del__(self):
        # A rejected local batch/restore candidate may survive in an exception
        # traceback. Its index itself pins the blocks until that last reference
        # exits; only then can its physical registration report actual removal.
        if getattr(self, 'native_workspace', None) is None or not self.native_revision:
            return
        self.blocks.clear()
        try:
            self.account_blocks(actual=True)
        except BaseException:
            # Retain the physical charge if notification itself is uncertain.
            # The weak registry deliberately does not infer release for us.
            pass

    @property
    def size(self):
        # Include the bounded index, list/tuple row pointers and descriptor
        # shells. These conservative metadata charges do not hide body copies.
        return (1024 + self.row_bytes + self.block_bytes + self.backing_bytes
                + 16 * self.rows + 768 * len(self.blocks) + 256 * len(self.spans))

    @staticmethod
    def _change_span(spans, start, stop, change):
        from bisect import bisect_left
        if start == stop:
            return spans, 0
        left = bisect_left(spans, (start,))
        if left and spans[left - 1][1] > start:
            left -= 1
        right, cursor, changed, delta = left, start, [], 0
        while right < len(spans) and spans[right][0] < stop:
            low, high, count = spans[right]
            if low < start:
                changed.append((low, start, count))
            if cursor < low:
                if change < 0:
                    raise _err('INVALID_CONTRACT', 'Native spool ownership lost its original span')
                changed.append((cursor, low, change))
                delta += low - cursor
            begin, end = max(start, low), min(stop, high)
            if count + change:
                changed.append((begin, end, count + change))
            else:
                delta -= end - begin
            cursor = end
            if high > stop:
                changed.append((stop, high, count))
            right += 1
        if cursor < stop:
            if change < 0:
                raise _err('INVALID_CONTRACT', 'Native spool ownership lost its original span')
            changed.append((cursor, stop, change))
            delta += stop - cursor
        return spans[:left] + changed + spans[right:], delta

    def prepare(self, record, *, remove=False):
        from demiflow.execution.contracts.buffer_layout import BufferRowRef, buffer_block_holding_facts
        from demiflow.execution.contracts.record_codec import retained_record_bytes, metadata_bytes, record_body_facts
        if type(record) is not Record:
            raise _err('INVALID_CONTRACT', 'Finite input requires an original Record')
        # Finalize the bounded immutable size facts once before indexing this
        # holder. Later codec reads must not grow a cached integer behind it.
        record_body_facts(record, self.bounds, need='all')
        change = -1 if remove else 1
        amount = retained_record_bytes(record, self.bounds)
        key, block, base, spans, backing = None, None, 0, self.spans, 0
        if type(record.inline) is BufferRowRef:
            value, block = record.inline, record.inline.block
            facts = buffer_block_holding_facts(block)
            key = facts.identity
            charge = facts.body_charge
            amount -= charge + facts.layout_bytes
            if value.field_map is not None:
                amount += metadata_bytes(value.field_map)
            original = self.blocks.get(key)
            if remove and original is None:
                raise _err('INVALID_CONTRACT', 'Finite input lost its original backing owner')
            if original is None or remove and original[1] == 1:
                # Old validated blocks without a cached parent proof remain
                # fully charged; no address-based exemption is guessed.
                incoming = facts.parent_spans if charge else ()
                parent_bytes = sum(high - low for low, high in incoming)
                if parent_bytes > charge:
                    raise _err('INVALID_CONTRACT', 'Finite backing proof exceeds its original charge')
                base = change * (charge - parent_bytes + facts.layout_bytes)
                for low, high in incoming:
                    spans, added = self._change_span(spans, low, high, change)
                    backing += added
                if len(spans) > self.bounds.max_nodes or len(self.blocks) + (original is None) > self.bounds.max_nodes:
                    raise _err('BUDGET_EXCEEDED', 'Finite backing index exceeds its original structural bound')
        block_count = len(self.blocks)
        if key is not None:
            original = self.blocks.get(key)
            block_count += 1 if original is None else -int(remove and original[1] == 1)
        size = (1024 + self.row_bytes + change * amount + self.block_bytes + base
                + self.backing_bytes + backing + 16 * (self.rows + change)
                + 768 * block_count + 256 * len(spans))
        return size, (change, amount, key, block, base, spans, backing)

    def commit(self, update, *, account=True):
        change, amount, key, block, base, spans, backing = update
        if account and change > 0 and key is not None and key not in self.blocks:
            self.account_blocks(self.blocks | {key: (block, 1)})
        self.rows += change
        self.row_bytes += change * amount
        self.block_bytes += base
        self.backing_bytes += backing
        self.spans = spans
        if key is not None:
            original = self.blocks.get(key)
            count = change + (0 if original is None else original[1])
            if count:
                self.blocks[key] = block, count
            else:
                del self.blocks[key]


class _SpoolPort:
    """Original Record segments, with persistence only under explicit permission."""

    def __init__(self, name: str, services: RuntimeServices, segment_rows: int, *,
                 memory_bytes: int, allow_spill: bool) -> None:
        if (type(memory_bytes) is not int or not 0 < memory_bytes < services.bounds.max_resident_bytes
                or type(segment_rows) is not int or not 0 < segment_rows <= CONTROL_INT_MAX
                or type(allow_spill) is not bool):
            raise _err('INVALID_CONTRACT', 'Finite spool requires explicit bounded memory and spill permission')
        self.name = name
        self._services = services
        self._segment_rows = min(segment_rows, _SPOOL_SEGMENT_ROWS)
        self._memory_bytes, self._allow_spill = memory_bytes, allow_spill
        self._codec_bytes = services.bounds.max_resident_bytes - memory_bytes
        from demiflow.execution.contracts.record_codec import metadata_bytes
        # The next authenticated store receipt coexists with its original
        # memory segment before takeover. Reserve its closed maximum shape;
        # this is metadata in P, never permission to acquire storage.
        self._spill_ref_bytes = (metadata_bytes(ArtifactRef('f' * 64, CONTROL_INT_MAX,
            's' * 128, '\U0010ffff' * 1024, IMAGE_MEDIA_TYPE)) if allow_spill else 0)
        self._holding = _SpoolHolding(services.bounds, getattr(services, 'native_workspace', None))
        self._refs: list[ArtifactRef | tuple[Record, ...]] = []
        self._ref_metadata_bytes = 0
        self._borrowed = []
        self._borrowed_proofs = {}
        self._borrowed_metadata_bytes = 0
        self._pending: list[Record] = []
        self._pending_bytes = 0
        self._segment_bytes = min(services.bounds.max_batch_bytes, max(1, self._codec_bytes // 8))
        self._pending_spill = None
        from demiflow.execution.contracts.recovery_contract import identity
        scope = getattr(services, 'kernel_spill_scope', None)
        work = getattr(services, 'work', None)
        self._owner = identity(['finite-spool-owner-v1',
            scope['scope_id'] if scope is not None else getattr(work, 'work_id', None),
            getattr(services, 'assignment_epoch', None), name])
        self._eoi = False
        self._count = 0
        self._bytes = 0
        if self.retained_resident_bytes + self._spill_ref_bytes > memory_bytes:
            raise _err('RESOURCE_INFEASIBLE', 'Finite spool descriptors exceed their original memory window')

    @property
    def retained_resident_bytes(self):
        return (self._holding.size + self._ref_metadata_bytes + self._borrowed_metadata_bytes
                + 512 + 64 * len(self._refs))

    @property
    def physical_resident_bytes(self):
        return self.retained_resident_bytes - self._holding.size + self._holding.physical_size

    @property
    def eoi(self) -> bool:
        return self._eoi

    @property
    def count(self) -> int:
        return self._count

    def limit_order_segments(self, maximum):
        if type(maximum) is not int or not 0 < maximum <= CONTROL_INT_MAX:
            raise _err('INVALID_CONTRACT', 'Ordering spool needs a positive original workspace')
        self._order_write_window = min(maximum, self._codec_bytes,
                                       getattr(self, '_order_write_window', self._codec_bytes))
        self._segment_bytes = min(self._segment_bytes, max(1, self._order_write_window // 8))

    def bounded_order_records(self, services, input_bytes, metadata_limit, *, ordered_members=False):
        from copy import copy
        from demiflow.execution.kernels.ordering import OrderingServices
        # Existing segments, borrowed descriptors and native parents remain
        # charged to this port's original P. The algorithm's E reader owns
        # only its new view/iterator and any ordering copy, then its actual
        # decoded bodies. Charging P again here can make a valid split fail.
        if (type(input_bytes) is not int or not 0 < input_bytes <= CONTROL_INT_MAX
                or type(metadata_limit) is not int or not 0 < metadata_limit <= CONTROL_INT_MAX
                or type(ordered_members) is not bool):
            raise _err('INVALID_CONTRACT', 'Ordering reader needs its original bounded subwindows')
        held = 512
        members = ()
        if ordered_members and self._borrowed:
            edge = self._borrowed[0]['input']['edge_id']
            members = next(channel.producer_partitions for channel in services.assignment.inputs
                           if channel.edge_id == edge)
            held += 512 + 128 * (len(members) + len(self._borrowed))
        if held > metadata_limit or held >= input_bytes:
            raise _err('BUDGET_EXCEEDED', 'ordering input descriptors exceed their reader subwindow')
        scoped = copy(self)
        scoped._services = OrderingServices(services, input_bytes)
        scoped._order_input_window = input_bytes - held
        if members:
            ordinals = {part: index for index, part in enumerate(members)}
            scoped._borrowed = sorted(self._borrowed, key=lambda item:
                (item['position'], ordinals[item['input']['producer']]))

        # Capture only the immutable service view. Capturing scoped itself
        # creates port -> callback -> port, keeping all borrowed input bodies
        # alive after the iterator closes until Python happens to collect it.
        ordering_services = scoped._services
        def call(function, *args, _frame_retained=0, **kwargs):
            return function(*args, resident_bytes=stage_work_buffer_bytes(
                ordering_services.assignment, work=ordering_services.work),
                retained=held + _frame_retained, **kwargs)

        scoped._order_frame_call = call
        return scoped.records(), held

    def push(self, record: Record) -> None:
        if self._eoi:
            raise _err("INVALID_CONTRACT", "push after port EOI", port=self.name)
        if type(record) is not Record:
            raise _err('INVALID_CONTRACT', 'Finite spool requires an original Record')
        next_count = _next_control_count(self._count, 'finite input rows')
        row_bytes = _input_row_bytes(record)
        if row_bytes > self._services.bounds.max_row_bytes:
            raise _err("BUDGET_EXCEEDED", "input spool row exceeds max_row_bytes", port=self.name)
        # A closed size projection only chooses segment boundaries. It does
        # not encode, freeze, copy or authorize the incoming business body.
        from demiflow.execution.contracts.record_codec import _json_shape, _record_metadata
        projected_wire = 512 + 6 * (row_bytes + _json_shape(_record_metadata(record),
            self._services.bounds.max_control_bytes)[0])
        if self._pending and self._pending_bytes + projected_wire > self._segment_bytes:
            self._flush()
        held, update = self._holding.prepare(record)
        overhead = self.retained_resident_bytes - self._holding.size
        # Include a future tuple/list segment descriptor before takeover.
        if held + overhead + 64 + self._spill_ref_bytes > self._memory_bytes and self._allow_spill:
            self._flush(persist=True)
            held, update = self._holding.prepare(record)
            overhead = self.retained_resident_bytes - self._holding.size
        if held + overhead + 64 + self._spill_ref_bytes > self._memory_bytes:
            raise _err('BUDGET_EXCEEDED', 'Finite input exceeds its original memory window', port=self.name)
        self._holding.commit(update)
        self._pending.append(record)
        self._count = next_count
        self._pending_bytes += projected_wire
        if len(self._pending) >= self._segment_rows:
            self._flush()

    def _flush(self, *, persist: bool = False, pending_only=False) -> None:
        if type(persist) is not bool or persist and not self._allow_spill:
            raise _err('INVALID_CONTRACT', 'Finite input has no original spill permission')
        if self._pending:
            self._refs.append(tuple(self._pending))
            self._pending = []
            self._pending_bytes = 0
        if not persist:
            return
        from demiflow.execution.contracts.record_codec import retained_record_bytes, metadata_bytes
        codec_bytes = min(self._codec_bytes, getattr(self, '_order_write_window', self._codec_bytes))
        for index, segment in enumerate(self._refs):
            if type(segment) is ArtifactRef or pending_only and self._pending_spill != index:
                continue
            if self._pending_spill != index:
                _check_stop(self._services)
            fragments, size = [], len(state_codec.RECORD_LIST_PREFIX) + len(state_codec.RECORD_LIST_SUFFIX)
            for record in segment:
                raw = state_codec.record_fragment(record, max_bytes=self._services.bounds.max_batch_bytes,
                    bounds=self._services.bounds,
                    resident_bytes=self.retained_resident_bytes + codec_bytes,
                    retained=max(0, self.retained_resident_bytes - retained_record_bytes(record, self._services.bounds))
                        + size + 64 * len(fragments))
                size += len(raw) + bool(fragments)
                if size > self._services.bounds.max_batch_bytes or size + 64 * len(fragments) > codec_bytes:
                    raise _err('BUDGET_EXCEEDED', 'Finite spool segment exceeds its original codec window')
                fragments.append(raw)
            if self._bytes + size > min(CONTROL_INT_MAX, self._services.bounds.max_spill_bytes):
                raise _err('BUDGET_EXCEEDED', 'input spool exceeds max_spill_bytes', port=self.name)
            if self.retained_resident_bytes + self._spill_ref_bytes > self._memory_bytes:
                raise _err('BUDGET_EXCEEDED', 'Finite spool has no room for the original storage receipt')
            # Check the bounded read peak before publishing a segment which
            # this original port could never decode on replay.
            if 2 * size + 128 * len(fragments) > codec_bytes:
                raise _err('BUDGET_EXCEEDED', 'Finite spool conversion exceeds its original codec window')
            raw = b''.join(state_codec.record_list_chunks(fragments))
            state_codec.admit_spool_image(raw, codec_bytes - size - 64 * len(fragments))
            del raw
            from demiflow.execution.worker.kernel_spill import spool_operation_id
            operation = spool_operation_id(self._services, port=self.name, segment=index)
            self._pending_spill = index
            ref = self._services.store.put(state_codec.record_list_chunks(fragments),
                max_bytes=size, media_type=IMAGE_MEDIA_TYPE, operation_id=operation)
            # The actual state-codec list uses its existing typed carrier.
            # Retain its full dependency closure before dropping the memory
            # segment. Unknown publication/retention retries the same slot.
            receipt = self._services.store.retain_closure(ref, owner=self._owner)
            if receipt.present is not True:
                raise _err('UNKNOWN_EFFECT', 'Finite spill closure was not confirmed')
            self._refs[index] = ref
            self._pending_spill = None
            self._bytes += size
            self._ref_metadata_bytes += metadata_bytes(ref)
            for record in segment:
                _, update = self._holding.prepare(record, remove=True)
                self._holding.commit(update)
            del record, segment
            self._holding.account_blocks()

    def finish(self) -> None:
        self._flush()
        self._eoi = True

    def adopt(self, entry):
        if self._eoi:
            raise _err('INVALID_CONTRACT', 'finite reference after port EOI', port=self.name)
        from demiflow.execution.worker.finite_input import validate_borrowed_entry
        validate_borrowed_entry(self._services, entry)
        if len(self._borrowed) >= self._services.bounds.max_partitions:
            raise _err('BUDGET_EXCEEDED', 'borrowed port membership exceeds max_partitions')
        if any((item['input']['edge_id'], item['input']['producer'], item['input']['target']) ==
               (entry['edge_id'], entry['producer'], entry['target']) for item in self._borrowed):
            raise _err('CORRUPT_ARTIFACT', 'duplicate borrowed input member')
        if self._count + entry['rows'] > CONTROL_INT_MAX:
            raise _err('BUDGET_EXCEEDED', 'Finite borrowed row count exceeds int63')
        candidate = {'position':len(self._refs) + bool(self._pending),'input':dict(entry)}
        state_codec.dumps(self._borrowed + [candidate], max_bytes=self._services.bounds.max_state_bytes)
        from demiflow.execution.contracts.record_codec import metadata_bytes
        added = metadata_bytes(candidate) + 128
        if self.retained_resident_bytes + added + 64 > self._memory_bytes:
            # Join can revalidate cached proofs. Keep every original descriptor.
            if self._borrowed_proofs:
                self._clear_borrowed_proofs()
            if self.retained_resident_bytes + added + 64 > self._memory_bytes:
                raise _err('BUDGET_EXCEEDED', 'Finite borrowed descriptors exceed their original window')
        self._flush()  # Seal only; preserve the local memory prefix without I/O.
        self._borrowed.append(candidate)
        self._borrowed_metadata_bytes += added
        from demiflow.execution.worker.finite_input import _ValidatedFiniteEntry
        if type(entry) is _ValidatedFiniteEntry:
            proof_bytes = metadata_bytes(entry) + 128
            if self.retained_resident_bytes + proof_bytes <= self._memory_bytes:
                self._borrowed_proofs[len(self._borrowed)-1] = entry
                self._borrowed_metadata_bytes += proof_bytes
        if not self._projection_metadata_fits():
            self._clear_borrowed_proofs()
        self._count += entry['rows']

    def whole_seal(self):
        if not self._eoi or self._pending or self._refs or not self._borrowed:
            raise _err('INVALID_CONTRACT', 'Whole write requires a completed finite exchange')
        distinct = {item['input']['seal_ref'] for item in self._borrowed}
        if len(distinct) != 1:
            raise _err('FENCED', 'Whole write input spans different finite seals')
        return next(iter(distinct))

    def records(self) -> Iterator[Record]:
        return _SpoolRecords(self)

    def _projection_metadata_fits(self):
        raw = state_codec.dumps(self._borrowed, max_bytes=self._services.bounds.max_state_bytes)
        return (3 * len(raw) <= self._services.bounds.max_state_bytes
                and self.retained_resident_bytes <= self._memory_bytes)

    def _clear_borrowed_proofs(self):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        self._borrowed_proofs.clear()
        self._borrowed_metadata_bytes = metadata_bytes(self._borrowed)

    def _retain_borrowed_proof(self, index, proof):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        if self._borrowed_proofs.get(index) is proof:
            return True
        previous = self._borrowed_proofs.get(index)
        added = metadata_bytes(proof) + 128 - (0 if previous is None else metadata_bytes(previous) + 128)
        if self.retained_resident_bytes + added > self._memory_bytes:
            return False
        self._borrowed_proofs[index] = proof
        self._borrowed_metadata_bytes += added
        return True

    def _join_records(self, fields):
        from demiflow.execution.worker.finite_input import validate_finite_members, validate_borrowed_entry, _validated_entry
        if not self._projection_metadata_fits():
            self._clear_borrowed_proofs()
            yield from self._records()
            return
        # Restored mappings carry no live capability. Revalidate each complete
        # original scope before returning any optimized join input.
        for index, item in enumerate(self._borrowed):
            entry = item['input']
            proof = self._borrowed_proofs.get(index)
            if proof is not None:
                _validated_entry(self._services, entry, proof)
                continue
            spec = validate_borrowed_entry(self._services, entry)
            verified = validate_finite_members(self._services, entry['seal_ref'], spec, target=entry['target'])
            from demiflow.execution.worker.finite_input import _ValidatedFiniteEntry
            if any(type(fresh) is not _ValidatedFiniteEntry for fresh in verified):
                self._clear_borrowed_proofs()
                yield from self._records()
                return
            for other, candidate in enumerate(self._borrowed):
                for fresh in verified:
                    if dict(fresh) == candidate['input']:
                        if not self._retain_borrowed_proof(other, fresh):
                            self._clear_borrowed_proofs()
                            yield from self._records()
                            return
            _validated_entry(self._services, entry, self._borrowed_proofs.get(index))
        yield from self._records(join_keys=fields)

    def _records(self, *, join_keys=None):
        from demiflow.execution.worker.finite_input import borrowed_records, borrowed_join_records
        borrowed = iter(self._borrowed)
        pending = next(borrowed, None)
        member_index = 0
        for index in range(len(self._refs) + 1):
            _check_stop(self._services)
            while pending is not None and pending['position'] == index:
                if join_keys is None:
                    yield from borrowed_records(self._services, pending['input'],
                        frame_call=getattr(self, '_order_frame_call', None))
                else:
                    from demiflow.execution.kernels.join_spool import _resident_limit
                    yield from borrowed_join_records(self._services, pending['input'],
                        self._borrowed_proofs[member_index], fields=join_keys,
                        row_window=max(1, _resident_limit(self._services)//4))
                member_index += 1
                pending = next(borrowed, None)
            if index < len(self._refs):
                ref = self._refs[index]
                if type(ref) is tuple:
                    yield from ref
                    continue
                window = min(getattr(self, '_order_input_window', self._codec_bytes), self._codec_bytes)
                options = {}
                if window is not None:
                    if 2 * ref.size_bytes + 4096 > window:
                        raise _err('BUDGET_EXCEEDED', 'shuffle input segment exceeds its reader subwindow')
                    options['chunk_bytes'] = min(4096, self._services.bounds.max_row_bytes, max(1, window // 32))
                data = b"".join(self._services.store.read(ref, max_bytes=ref.size_bytes, **options))
                if window is not None:
                    state_codec.admit_spool_image(data, window)
                records = state_codec.loads(data, max_bytes=self._services.bounds.max_batch_bytes)
                if type(records) is not list or any(type(record) is not Record for record in records):
                    raise _err('CORRUPT_ARTIFACT', 'Finite spool artifact is not an original Record segment')
                yield from records
                del records, data
        for record in self._pending:
            _check_stop(self._services)
            yield record

    def release(self) -> None:
        if self._pending_spill is not None:
            # Drain only the original admitted operation; cancellation never
            # discards its bytes or initiates unrelated new spill writes.
            self._flush(persist=True, pending_only=True)
        errors, remaining = [], []
        for ref in self._refs:
            if type(ref) is tuple:
                continue
            try:
                receipt = self._services.store.release_closure(ref, owner=self._owner)
                if receipt.present is not None:
                    raise _err('UNKNOWN_EFFECT', 'Finite spill closure release was not confirmed')
            except BaseException as exc:
                remaining.append(ref)
                errors.append(exc)
        self._refs = remaining
        # A borrower never releases or deletes the producer's immutable refs.
        self._borrowed = []
        self._borrowed_proofs = {}
        self._pending = []
        self._pending_bytes = 0
        self._holding.clear()
        from demiflow.execution.contracts.record_codec import metadata_bytes
        self._ref_metadata_bytes = sum(metadata_bytes(ref) for ref in remaining)
        self._borrowed_metadata_bytes = 0
        self._bytes = sum(ref.size_bytes for ref in remaining)
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise BaseExceptionGroup('spool cleanup failed', errors)

    def _stable_image(self, image):
        from demiflow.execution.contracts.record_codec import admit_workspace, raw_workspace
        maximum = self._services.bounds.max_state_bytes
        window = self._services.bounds.max_resident_bytes
        state_codec.measure(image, max_bytes=maximum, workspace_bytes=window)
        raw = state_codec.dumps(image, max_bytes=maximum,
            admit=lambda amount: admit_workspace(self.retained_resident_bytes + amount,
                self._services.bounds, resident_bytes=window))
        admit_workspace(self.retained_resident_bytes + len(raw) + raw_workspace(raw, typed=False),
            self._services.bounds, resident_bytes=window)
        return state_codec.loads(raw, max_bytes=maximum)

    def snapshot(self) -> dict[str, Any]:
        # The codec creates an independent data-only image. No live peer,
        # mutable body, store write or change to this port crosses capture.
        return self._stable_image(self._capture_image())

    def _capture_image(self):
        # Kernel capture already fixes and encodes this image under the same
        # business lock. Avoid an intermediate encode/decode whose temporary
        # copies would consume the separate live input port's codec window.
        return {
            "refs": list(self._refs), "pending": list(self._pending),
            "eoi": self._eoi, "count": self._count, "bytes": self._bytes,
            **({'borrowed': [{'position': item['position'], 'input': dict(item['input'])}
                            for item in self._borrowed]} if self._borrowed else {}),
        }

    def restore(self, snap: Mapping[str, Any]) -> None:
        self._install_restore(self._prepare_restore(snap))

    def _prepare_restore(self, snap):
        """Read and prove an image without acquiring or releasing its owners."""
        fields = {'refs', 'pending', 'eoi', 'count', 'bytes'}
        if (type(snap) is not dict or set(snap) not in (fields, fields | {'borrowed'})
                or type(snap['refs']) is not list or type(snap['pending']) is not list
                or type(snap['eoi']) is not bool
                or any(type(snap[key]) is not int or not 0 <= snap[key] <= CONTROL_INT_MAX
                       for key in ('count', 'bytes'))):
            raise _err('CORRUPT_ARTIFACT', 'Invalid original finite spool image')
        if self._refs or self._pending or self._borrowed or self._count:
            raise _err('INVALID_CONTRACT', 'Finite restore requires an empty original port')
        if (len(snap['pending']) > self._segment_rows or snap['eoi'] and snap['pending']
                or len(snap['refs']) > self._memory_bytes // 64):
            raise _err('CORRUPT_ARTIFACT', 'Invalid finite segment membership')
        from demiflow.execution.contracts.buffer_layout import BufferRowRef
        def records(segment):
            if type(segment) not in (tuple, list) or len(segment) > self._segment_rows:
                raise _err('CORRUPT_ARTIFACT', 'Invalid finite memory segment')
            for record in segment:
                if type(record) is not Record or type(record.inline) is BufferRowRef:
                    raise _err('CORRUPT_ARTIFACT', 'Finite image contains a live or invalid Record owner')
                if _input_row_bytes(record) > self._services.bounds.max_row_bytes:
                    raise _err('BUDGET_EXCEEDED', 'restored spool row exceeds max_row_bytes')
            return segment
        records(snap['pending'])
        for segment in snap['refs']:
            if type(segment) is ArtifactRef:
                if (segment.store_id != self._services.store.store_id or segment.media_type not in (IMAGE_MEDIA_TYPE, RECORD_MEDIA_TYPE)
                        or segment.size_bytes > self._services.bounds.max_batch_bytes):
                    raise _err('CORRUPT_ARTIFACT', 'Finite image reference differs from its original store or codec')
            elif type(segment) is not tuple or not records(segment):
                raise _err('CORRUPT_ARTIFACT', 'Invalid finite image segment')
        borrowed = snap.get('borrowed', [])
        if type(borrowed) is not list or len(borrowed) > self._services.bounds.max_partitions:
            raise _err('CORRUPT_ARTIFACT', 'invalid borrowed input membership')
        from demiflow.execution.worker.finite_input import validate_borrowed_entry
        previous, members = 0, set()
        for item in borrowed:
            if (type(item) is not dict or set(item) != {'position', 'input'}
                    or type(item['position']) is not int
                    or not previous <= item['position'] <= len(snap['refs'])):
                raise _err('CORRUPT_ARTIFACT', 'borrowed input order differs from owned prefix')
            validate_borrowed_entry(self._services, item['input'])
            entry = item['input']
            member = entry['edge_id'], entry['producer'], entry['target']
            if member in members:
                raise _err('CORRUPT_ARTIFACT', 'duplicate borrowed input member')
            members.add(member)
            previous = item['position']
        # All validation and admission happens on an unpublished candidate.
        # A failed artifact read, count proof or copy leaves this port empty.
        image = self._stable_image(snap)
        candidate = _SpoolPort(self.name, self._services, self._segment_rows,
                              memory_bytes=self._memory_bytes, allow_spill=self._allow_spill)
        candidate._refs = image['refs']
        candidate._borrowed = image.get('borrowed', [])
        candidate._pending = image['pending']
        from demiflow.execution.contracts.record_codec import metadata_bytes, _json_shape, _record_metadata
        candidate._borrowed_metadata_bytes = metadata_bytes(candidate._borrowed)
        count, size = sum(item['input']['rows'] for item in borrowed), 0
        for segment in (*candidate._refs, candidate._pending):
            if type(segment) is ArtifactRef:
                candidate._ref_metadata_bytes += metadata_bytes(segment)
                data = b''.join(self._services.store.read(segment, max_bytes=segment.size_bytes,
                    chunk_bytes=min(4096, self._codec_bytes)))
                state_codec.admit_spool_image(data, self._codec_bytes)
                decoded = state_codec.loads(data, max_bytes=self._services.bounds.max_batch_bytes)
                records(decoded)
                count += len(decoded)
                size += segment.size_bytes
                del data, decoded
                continue
            count += len(segment)
            for record in segment:
                held, update = candidate._holding.prepare(record)
                if held + candidate.retained_resident_bytes - candidate._holding.size > self._memory_bytes:
                    raise _err('BUDGET_EXCEEDED', 'Restored finite input exceeds its original memory window')
                candidate._holding.commit(update)
        if count != snap['count'] or size != snap['bytes'] or size > self._services.bounds.max_spill_bytes:
            raise _err('CORRUPT_ARTIFACT', 'Finite spool image row or byte count differs from its actual segments')
        if candidate.retained_resident_bytes > self._memory_bytes:
            raise _err('BUDGET_EXCEEDED', 'Restored finite descriptors exceed their original window')
        candidate._pending_bytes = sum(512 + 6 * (_input_row_bytes(record)
            + _json_shape(_record_metadata(record), self._services.bounds.max_control_bytes)[0])
            for record in candidate._pending)
        candidate._eoi, candidate._count, candidate._bytes = snap['eoi'], count, size
        return candidate

    def _install_restore(self, candidate):
        # Acquire current-work custody before a saved owner may retire. On
        # failure preserve the installed prefix for original close/retry.
        for ref in candidate._refs:
            if type(ref) is ArtifactRef:
                if ref not in self._refs:
                    self._refs.append(ref)
                    from demiflow.execution.contracts.record_codec import metadata_bytes
                    self._ref_metadata_bytes += metadata_bytes(ref)
                    self._bytes += ref.size_bytes
                if self._services.store.retain_closure(ref, owner=self._owner).present is not True:
                    raise _err('UNKNOWN_EFFECT', 'Restored finite spill custody was not confirmed')
        old_holding = self._holding
        for name in ('_refs', '_pending', '_pending_bytes', '_holding', '_borrowed',
                     '_borrowed_proofs', '_borrowed_metadata_bytes', '_ref_metadata_bytes',
                     '_eoi', '_count', '_bytes'):
            setattr(self, name, getattr(candidate, name))
        old_holding.clear()


class _SpoolRecords:
    """Ordinary Record iterator with an explicit kernel-only join projection."""
    def __init__(self, port):
        self.port = port
        self._iterator = None

    def __iter__(self):
        return self

    def __next__(self):
        if self._iterator is None:
            self._iterator = self.port._records()
        return next(self._iterator)

    def within_offset_budget(self, maximum_rows):
        """The closed port owns a repeatable immutable input, including any borrowed prefix."""
        if self._iterator is not None or not self.port.eoi:
            return None
        if self.port.count > maximum_rows:
            return None
        return self.port._records()

    def for_join(self, fields):
        if self._iterator is not None:
            raise _err('INVALID_CONTRACT', 'cannot project a partially consumed spool')
        return self.port._join_records(fields)

    def close(self):
        if self._iterator is not None:
            self._iterator.close()


def _exceeds_record_batch(records, services):
    """At a tight business byte boundary charge exact typed bytes for source IPC rows."""
    maximum = services.bounds.max_batch_bytes
    if sum(record.encoded_bytes for record in records) <= maximum:
        return False
    from demiflow.execution.storage.arrow_payload import batch_cache
    from demiflow.execution.contracts.record_codec import ARROW_BATCH_MEDIA
    from demiflow.execution.contracts.record_codec import mapped_row_bytes
    total = 0
    for record in records:
        if record.payload_ref is not None and record.payload_ref.media_type == ARROW_BATCH_MEDIA:
            batch, index = batch_cache(services.store, services.bounds, assignment=getattr(services, 'assignment', None)).locate(record)
            total += mapped_row_bytes(batch, index, services.bounds.max_row_bytes)
        else:
            total += record.encoded_bytes
        if total > maximum:
            return True
    return False


class OperatorInstancePool:
    """Retain detachable operators under one original physical Worker owner."""

    def __init__(self):
        self._owned = {}
        self._idle = set()

    def borrow(self, key):
        if key not in self._idle:
            if key in self._owned:
                raise _err('FENCED', 'Resident operator slot still owns an earlier work')
            return None
        self._idle.remove(key)
        return self._owned[key]

    def own(self, key, instance):
        if key in self._owned:
            raise _err('FENCED', 'Resident operator slot already has an owner')
        self._owned[key] = instance

    def park(self, key, instance):
        if self._owned.get(key) is not instance or key in self._idle:
            raise _err('FENCED', 'Resident operator slot has no current owner')
        self._idle.add(key)

    def close_instance(self, key, instance, *, deadline=None):
        if self._owned.get(key) is not instance:
            raise _err('FENCED', 'Resident operator close has the wrong owner')
        self._idle.discard(key)
        instance.close(deadline=deadline)
        del self._owned[key]

    def close(self, *, deadline=None):
        """Physically close all retained owners after the Worker stops admitting work."""
        errors = []
        for key, instance in tuple(self._owned.items()):
            try:
                self.close_instance(key, instance, deadline=deadline)
            except BaseException as exc:
                errors.append(exc)
        if errors:
            raise BaseExceptionGroup('resident operator cleanup failed', errors)


class OperatorKernel:
    """K016: the only concrete Kernel; construction performs no execution."""

    def __init__(self, spec: KernelSpec, *, services: RuntimeServices, partition_id: str,
                 finite_services: RuntimeServices | None = None,
                 instance_pool: OperatorInstancePool | None = None) -> None:
        if spec.kind not in KERNEL_KINDS:
            raise _err("INVALID_CONTRACT", "unknown kernel kind", kind=spec.kind)
        from demiflow.execution.contracts.dataflow import PartitionWork
        work = getattr(services, 'work', None)
        if type(work) is not PartitionWork or partition_id != work.partition_id:
            raise _err('INVALID_CONTRACT', 'Kernel requires its original bound work and partition')
        if finite_services is not None and (
                getattr(finite_services, 'work', None) != work
                or getattr(finite_services, 'assignment_epoch', None) != getattr(services, 'assignment_epoch', None)):
            raise _err('FENCED', 'Finite services differ from the kernel original work binding')
        self._spec = spec
        self._work_binding = (work, getattr(services, 'assignment_epoch', None))
        from demiflow.execution.operator_bindings.work import resolve_operator_adapter
        self._adapter = resolve_operator_adapter(spec)
        self._instance_pool = instance_pool
        self._resident_slots = {}
        from demiflow.execution.journal.dataflow_operator_observations import CallbackObservations
        self.observations = CallbackObservations(diagnostics=getattr(services, 'diagnostics', None),
            occurrence=_occurrence(spec), assignment_epoch=getattr(services, 'assignment_epoch', None))
        self._services = services
        self._finite_services = services if finite_services is None else finite_services
        self._spool_spill_allowed = False
        self._kernel_spill_store = None
        if any(port.requirement == 'finite_complete' or spec.kind == 'union' for port in spec.inputs):
            from demiflow.execution.worker.kernel_spill import bind_kernel_spill
            self._finite_services, self._spool_spill_allowed = bind_kernel_spill(
                self._finite_services, occurrence=_occurrence(spec))
            if self._finite_services is not (services if finite_services is None else finite_services):
                self._kernel_spill_store = self._finite_services.store
        working = kernel_working_bytes(spec)
        self._finite_windows = finite_spool_windows(spec, bounds=services.bounds, memory_bytes=working)
        self._spool_services = _FiniteWindowServices(self._finite_services,
            self._finite_windows['port_bytes'] + self._finite_windows['codec_bytes'])
        self._recovery_services = _FiniteWindowServices(services,
            self._finite_windows['recovery_input_bytes'] + self._finite_windows['codec_bytes'])
        if any(port.requirement == 'finite_complete' or spec.kind == 'union' for port in spec.inputs):
            self._finite_services = _FiniteWindowServices(self._finite_services, self._finite_windows['execution_bytes'])
        from demiflow.execution.storage.record_schema import RecordSchemas
        self._schemas = RecordSchemas(services)
        self._partition_id = partition_id
        self._occurrence = _occurrence(spec)
        self._instance: Any = None
        self._shared_actor = None
        self._recovery_rows = None
        self._recovery_buffering = False
        self._started = False
        self._reducer_retained_bytes = 0
        self._order_retained_bytes = 0
        self._closed = False
        self._closing = False
        self._restored = False
        self._restore_binding = None
        self._operator_restore_inputs = None
        self._operator_restore_image = None
        self._operator_restore_withdrawn = False
        self._image: dict[str, Any] | None = None
        self._segment_rows = _segment_rows(services)
        self._ports: dict[str, _SpoolPort] = {
            port.name: _SpoolPort(port.name, self._spool_services, self._segment_rows,
                                 memory_bytes=self._finite_windows['port_bytes'], allow_spill=self._spool_spill_allowed)
            for port in spec.inputs
            if port.requirement == "finite_complete" or spec.kind == "union"
        }
        if spec.kind == 'RandomShuffleOp' and 'shuffle_order_version' in spec.configuration:
            from demiflow.execution.kernels.shuffle_order import shuffle_windows
            from demiflow.execution.contracts.dataflow_kinds import SHUFFLE_ORDER_FIELD, SHUFFLE_ORDER_VERSION
            if spec.configuration[SHUFFLE_ORDER_FIELD] != SHUFFLE_ORDER_VERSION:
                raise _err('INVALID_CONTRACT', 'unknown seeded shuffle ordering version')
            windows = shuffle_windows(self._finite_services)
            for port in self._ports.values():
                port.limit_order_segments(windows.input_bytes - windows.metadata_bytes)
        elif spec.kind == 'SortOp' and spec.configuration.get('wide_body_refs'):
            from demiflow.execution.kernels.ordering import sort_windows
            input_bytes, metadata_bytes, _ = sort_windows(self._finite_services)
            for port in self._ports.values():
                port.limit_order_segments(input_bytes - metadata_bytes)
        elif spec.kind == 'AggregateOp':
            from demiflow.execution.kernels.aggregate import aggregate_window
            input_bytes, _ = aggregate_window(spec, self._finite_services)
            for port in self._ports.values():
                port.limit_order_segments(input_bytes)
        self._port_order = tuple(port.name for port in spec.inputs)
        self._batch: list[Record] = []
        self._operator_inputs = False
        self._operator_state_workspace = None
        self._batch_input_tokens = []
        self._batch_holding = _SpoolHolding(services.bounds, getattr(services, 'native_workspace', None))
        self._invoking_batches = []
        self._batch_retained_bytes = 0
        self._batch_deadline = None
        self._batch_ordinal = 0
        self._batch_membership = None
        self._fixed_write_batch = spec.configuration.get('completion_barrier') == 'ordered_fixed_write'
        self._max_batch = int(spec.configuration.get("batch_size") or spec.configuration.get("max_batch") or spec.configuration.get("default_batch_size") or 256)
        self._groups: dict[str, list[dict[str, Any]]] = {}
        self._group_base: dict[str, dict[str, Any]] = {}
        self._group_materials: dict[str, list[tuple[ArtifactRef, ...]]] = {}
        self._timer_deadline: int | None = None
        self._group_bytes = {}
        self._group_buffer_bytes = 0
        self._group_retained_bytes = 0
        self._emitted = 0
        self._skip = 0
        self._finish_cursor = None
        self.aggregate_state: AggregateState | None = None
        self._spool_owner_refs: list[ArtifactRef] = []
        self._sort_owner_refs: list[ArtifactRef] = []
        self._ordering_iterators = []
        self._instances = []
        import threading
        self._instance_lock = threading.RLock()
        self._private_declarations = {}
        self._calls = None
        self._concurrency = int(spec.configuration.get('concurrency') or 1)
        self._worker_scope = spec.configuration.get('callable_scope') == 'worker'
        self.recovery_restriction = None
        self._task_rows = spec.configuration.get('task_batch_rows')
        if self._task_rows is not None and (type(self._task_rows) is not int or self._task_rows < 1
                or spec.configuration.get('streaming_map') or self._concurrency != 1):
            raise _err('INVALID_CONTRACT', 'invalid logical callback task policy')
        self._task_frontier = 0
        self._task_ordinal = None
        # A private task can retire its semantic owner while the invocation
        # cursor still belongs to this occurrence. The live instance remains
        # authoritative when present; this field carries its cursor across the
        # owner-free boundary and repeated checkpoints there.
        self._task_call_ordinal = 0
        self._task_group = spec.configuration.get('task_group', self._occurrence)
        self._task_origin = spec.configuration.get('task_origin', True)
        if type(self._task_origin) is not bool:
            raise _err('INVALID_CONTRACT', 'invalid logical task origin')
        self._program = None
        self._task_function_slots = False

        self._measured_task = bool(self._task_rows and spec.state != 'none'
                                   and getattr(services, 'measured_workspace', False))

    def _admit_task_workspace(self, size):
        maximum = self._services.bounds.max_resident_bytes
        if size > maximum:
            raise _err('RESOURCE_INFEASIBLE',
                       f'task workspace needs {size} bytes, stage granted {maximum} bytes '
                       f'(occurrence_id={self._occurrence})',
                       required_bytes=size, granted_bytes=maximum, occurrence_id=self._occurrence)

    def _task_field_size(self, fields, *, copy=False):
        # Only a validated closed tree reaches this point. Charge existing
        # Python data and, for a detached copy, the JSON write/read workspace.
        from demiflow.execution.contracts.record_codec import json_copy_workspace, metadata_bytes
        size = metadata_bytes(fields)
        if copy:
            return size + json_copy_workspace(fields)
        return size

    def _task_state_bytes(self, *, copy=False):
        instance = self._instance
        if instance is None:
            return 0
        from demiflow.execution.kernels.task_scope import measurable_task_fields
        target, args, kwargs = self._function_slots(instance)
        fields = measurable_task_fields(target, args, kwargs, self._occurrence)
        size = self._task_field_size(fields, copy=copy)
        self._admit_task_workspace(size)
        return size

    # -- K017 start ---------------------------------------------------------
    def start(self) -> None:
        if self._closed or self._closing:
            raise _err("INVALID_CONTRACT", "cannot start a closed kernel")
        if self._started:
            return
        self._validate_profile()
        try:
            if self._adapter.requires_instance:
                count = self._concurrency if self._worker_scope else 1
                self._instances = [None] * count
                key = self._adapter.program_key
                program = self._services.programs.get(key)
                self._program = program
                from demiflow.data.plan import CallableSpec
                factory = (program is not None and isinstance(program.value, CallableSpec)
                           and program.value.is_class and self._shared_actor is None)
                # Existing instances own lifecycle even for empty input. Class
                # declarations acquire resources only for an invoked/restored slot.
                if self._task_rows:
                    # LoadedProgram is the sealed declaration, never an active
                    # instance. Retain only its existing reference, not a second
                    # resident serialized copy of the whole program.
                    if program is None:
                        raise _err('INVALID_CONTRACT', 'task kernel requires a staged program')
                    from demiflow.execution.compiler_support.operator_policy import task_uses_function_slots
                    self._task_function_slots = task_uses_function_slots(program.value)
                    if self._measured_task:
                        from demiflow.execution.compiler_support.operator_policy import task_has_measurable_state
                        if self._shared_actor is not None or not task_has_measurable_state(program.value):
                            raise _err('INVALID_CONTRACT', 'elastic state needs a private measurable task')
                # A restored task constructs only if its snapshot has a live
                # partial batch. Completed task boundaries do not rerun hooks.
                if not factory and not (self._task_rows and self._image is not None):
                    for slot in range(count):
                        self._create_instance(slot)
                execution_slots = (getattr(self._services, 'execution_slots', None)
                                   if self._spec.configuration.get('control_declaration_id') is not None else None)
                if self._spec.configuration.get('control_declaration_id') is not None and execution_slots is None:
                    raise _err('INVALID_CONTRACT', 'Controlled callback has no original execution-slot owner')
                from demiflow.execution.operator_bindings.checkpoint import pending_image_capability
                pending = pending_image_capability(self._spec)
                # A single live call still needs the original bounded queue
                # when its sealed adapter permits fixing pending input. Calling
                # it directly would block the business thread that captures it.
                if (self._concurrency > 1 or execution_slots is not None
                        or pending is not None and pending['snapshot_pending']):
                    from demiflow.execution.kernels.concurrent_calls import ConcurrentCalls
                    byte_limit = None
                    minimum = self._spec.configuration.get('codec_min_bytes')
                    credit = self._spec.configuration.get('call_input_min_bytes')
                    reserve = self._spec.configuration.get('call_output_min_bytes')
                    if reserve is not None and credit is None:
                        raise _err('INVALID_CONTRACT', 'call output reserve has no sealed input credit')
                    if credit is not None:
                        if minimum is None:
                            raise _err('INVALID_CONTRACT', 'call input credit has no sealed minimum')
                        # A plan sealed with an output reserve kept one output for
                        # one call in its minimum; earlier plans kept one per slot.
                        grant = self._spec.profile.requests['memory_bytes']
                        byte_limit = credit + (reserve or 0) + grant - minimum
                    self._calls = ConcurrentCalls(self._concurrency, check_stop=self._services.check_stop,
                                                  byte_limit=byte_limit, output_reserve=reserve or 0,
                                                  bounds=self._services.bounds,
                                                  native_workspace=getattr(self._services, 'native_workspace', None),
                                                  resident_limit=min(kernel_working_bytes(self._spec),
                                                      self._services.bounds.max_resident_bytes),
                                                  execution_slots=execution_slots,
                                                  occurrence_id=self._occurrence,
                                                  ordered=self._spec.configuration.get('ordered_output', False),
                                                  snapshot_pending=bool((pending or {}).get('snapshot_pending')))
            from demiflow.execution.contracts.dataflow_kinds import NATIVE_BATCH_KINDS as KINDS
            from demiflow.execution.kernels.batch_membership import NativeBatchMembership
            if self._spec.kind in KINDS or self._fixed_write_batch:
                facts = self._spec.configuration.get('execution_contract')
                if facts is not None and facts['batch_membership'] != 'fixed':
                    raise _err('INVALID_CONTRACT', 'Original native batch requires its sealed fixed membership')
                self._batch_membership = NativeBatchMembership(self._services,self._occurrence,self._partition_id,
                    write_selection_replay=bool(self._fixed_write_batch
                                                and self._spec.state == 'adapter'))
            if self._image is not None:
                self._apply_image(self._image)
            self._started = True
        except BaseException as error:
            try:
                self._cleanup_on_failure()
            except BaseException as cleanup:
                error.add_note(f'Original kernel cleanup remains pending: {cleanup!r}')
                raise error from cleanup
            raise

    def _mark_recovery_restriction(self, reason):
        self.recovery_restriction = reason
        self._services.journal.restrict_recovery(self._occurrence)

    def _operator_state_binding(self, slot):
        from demiflow.execution.operator_bindings.work import OperatorStateBinding
        from demiflow.execution.kernels.task_scope import snapshot_resident_function, restore_resident_function
        from demiflow.execution.kernels.operator_state import snapshot_auto_state, restore_auto_state

        assignment = self._services.assignment
        owner = self._shared_actor.binding['state_owner'] if self._shared_actor is not None else self._occurrence
        return OperatorStateBinding(
            identity_parts=(assignment.run_id, assignment.action_id, owner, self._partition_id,
                            slot if self._worker_scope else 0,
                            (self._task_ordinal or 0) if self._task_rows and self._shared_actor is None else None),
            parallelism=1 if self._worker_scope else self._concurrency,
            mark_restriction=self._mark_recovery_restriction,
            snapshot_function=snapshot_resident_function, restore_function=restore_resident_function,
            snapshot_instance=snapshot_auto_state, restore_instance=restore_auto_state,
        )

    def _resident_key(self, slot, declaration):
        capabilities = self._spec.configuration.get('execution_contract', {})
        if capabilities.get('instance_scope') != 'instance':
            return None
        if self._shared_actor is not None or self._task_rows or self._adapter.admits is None:
            raise _err('INVALID_CONTRACT', 'Resident operator has no independently detachable owner')
        if not self._adapter.admits(declaration):
            raise _err('FENCED', 'Resident operator differs from the trusted passive factory')
        work = self._services.work
        if self._instance_pool is None or work is None:
            return None
        assignment = self._services.assignment
        lease = assignment.lease
        if work.partition_id != self._partition_id:
            raise _err('FENCED', 'Resident operator partition differs from its work view')
        binding = self._spec.configuration['binding_adapter']
        # plan_id encloses the spec/profile. The physical lease and program
        # digest distinguish grant, boot and verified owner of the stage slot.
        return (assignment.run_id, assignment.action_id, assignment.attempt, assignment.fence,
                assignment.plan_id, assignment.plan_revision, lease.allocation_id, lease.boot_id,
                lease.grant_ref, work.stage_id, self._occurrence, self._program.digest,
                binding['adapter_id'], binding['version'], slot)

    def _install_instance(self, slot, instance):
        instance.native_scope = self._native_scope(slot)
        if self._task_rows and self._shared_actor is None and not self._worker_scope:
            instance.native_call_ordinal = self._task_call_ordinal
        self._instances[slot] = instance
        if slot == 0:
            self._instance = instance

    def _native_scope(self, slot):
        from demiflow.execution.contracts.dataflow_kinds import native_work_scope
        work, epoch = self._work_binding
        if (type(epoch) is not int or not 0 < epoch <= CONTROL_INT_MAX
                or self._services.work != work or self._services.assignment_epoch != epoch):
            raise _err('FENCED', 'Native invocation lost its original work binding')
        return native_work_scope(self._occurrence, self._partition_id, work.work_id,
                                 slot=slot if self._worker_scope else None)

    def _detach_slot(self, instance, *, deadline):
        from functools import partial
        from demiflow.execution.operator_bindings.work import detach_work
        if isinstance(instance, AsyncInstance):
            instance.detach_work(partial(detach_work, adapter=self._adapter), deadline=deadline)

    def _close_slot(self, slot, instance, *, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + self._services.bounds.timeout_ms / 1000
        self._detach_slot(instance, deadline=deadline)
        key = self._resident_slots.get(slot)
        if key is not None:
            self._instance_pool.close_instance(key, instance, deadline=deadline)
        elif isinstance(instance, AsyncInstance):
            instance.close(deadline=deadline)
        else:
            _close_instance(instance)
        # Failed/unknown close retains the original decoded declaration.
        self._private_declarations.pop(slot, None)

    def _create_instance(self, slot):
        with self._instance_lock:
            if (type(slot) is not int or not 0 <= slot < len(self._instances)
                    or self._services.work != self._work_binding[0]
                    or self._services.assignment_epoch != self._work_binding[1]):
                raise _err('FENCED', 'Private program loading lost its original work slot')
            if self._instances[slot] is not None:
                return
            if slot in self._private_declarations:
                raise _err('FENCED', 'Failed private program still owns its original slot')
            self._services.check_stop()
            return self._create_instance_owned(slot)

    def _create_instance_owned(self, slot):
        from dataclasses import replace
        from demiflow.data.plan import CallableSpec
        from demiflow.execution.kernels.task_scope import clone_resident_callable
        from demiflow.execution.compiler_support.operator_policy import function_residency_kind

        declaration = self._program.value if self._program is not None else None
        if self._task_rows and self._shared_actor is None and not self._task_function_slots:
            if self._program.load_private is None:
                raise _err('INVALID_CONTRACT', 'task kernel requires a private verified program')
            declaration = self._program.load_private()
            self._private_declarations[slot] = declaration
        # A by-reference function can still own mutable defaults. Detach the
        # admitted slots even when the surrounding declaration was reloaded.
        if self._shared_actor is None and isinstance(declaration, CallableSpec) and (
                self._task_function_slots or self._spec.state == 'adapter' and
                function_residency_kind(declaration.target, call_args=declaration.call_args,
                                        call_kwargs=declaration.call_kwargs) == 'adapter'):
            if self._measured_task:
                from demiflow.execution.kernels.task_scope import measurable_task_fields
                fields = measurable_task_fields(declaration.target, declaration.call_args,
                                                declaration.call_kwargs, self._occurrence)
                self._admit_task_workspace(self._task_field_size(fields, copy=True)
                                           + self._restore_workspace_bytes())
            target, args, kwargs = clone_resident_callable(declaration.target,
                max_bytes=self._services.bounds.max_state_bytes,
                call_args=declaration.call_args, call_kwargs=declaration.call_kwargs, occurrence=self._occurrence)
            declaration = replace(declaration, target=target, call_args=args, call_kwargs=kwargs)
        from demiflow.execution.operator_bindings.work import bind_tasks, bind_work, bind_explicit_resources

        key = self._resident_key(slot, declaration)

        def bind(target, *, rebind=False):
            return bind_work(target, self._spec, occurrence=self._occurrence, services=self._services,
                             state_binding=lambda: self._operator_state_binding(slot),
                             adapter=self._adapter, rebind=rebind)

        borrowed = None if key is None else self._instance_pool.borrow(key)
        if borrowed is not None:
            self._resident_slots[slot] = key
            self._install_instance(slot, borrowed)
            deadline = time.monotonic() + self._services.bounds.timeout_ms / 1000
            borrowed.rebind_work(self._services, lambda target: bind(target, rebind=True), deadline=deadline)
            return

        # Only the original explicit argument graph is rebound. The business
        # factory sees these values; its target and semantic owner are unchanged.
        declaration, resources = bind_explicit_resources(declaration, spec=self._spec,
            services=self._services, occurrence=self._occurrence)
        lifecycle = None  # Lifecycle control stays in AsyncInstance, not diagnostics.
        # A unified row map may return an awaitable dynamically even when its
        # synchronous entry runs in the original bounded thread pool. Resolve
        # that value on this instance's existing loop under the same call hold.
        await_calls = (self._spec.configuration.get('row_result') == 'mapping'
                       if self._spec.kind in {'MapOp', 'BoundMapOp'} else
                       self._spec.configuration.get('execution') != 'thread')
        partial = None
        def retain_partial(instance):
            instance._adapter_detached = True
            self._install_instance(slot, instance)
        if self._shared_actor is None:
            # Retain a real lifecycle owner before resource wiring, the user
            # factory or work binding can fail. Until a target exists there is
            # no semantic adapter to detach and no user close hook to call.
            partial = AsyncInstance(object(), self._services, lifecycle=lifecycle,
                timeout=self._spec.configuration.get('hard_timeout'),
                await_calls=await_calls, resident=key is not None)
            retain_partial(partial)
            if resources is not None:
                partial.bind_resources(resources)
        else:
            partial = self._shared_actor.acquire(self._occurrence, object(), self._services,
                lifecycle=lifecycle, timeout=self._spec.configuration.get('hard_timeout'),
                await_calls=await_calls, resources=resources, retain=retain_partial)
        target = _resolve_instance(self._spec, self._services, declaration=declaration)
        partial.target = target
        if self._shared_actor is None:
            partial.owner = self._state_owner(target)
        partial._adapter_detached = False
        instance = bind(target)
        owner = self._state_owner(instance)
        if self._shared_actor is not None:
            state_adapter = self._shared_actor.state_adapter
            if state_adapter is not None:
                owner = state_adapter.bind(self._occurrence, owner, services=self._services,
                    state_binding=self._operator_state_binding(slot))
            if owner is not self._shared_actor.owner:
                raise _err('CORRUPT_ARTIFACT', 'Shared actor call resolved to a different owner')
        partial.target, partial.owner = instance, owner
        partial.bind_lifecycle(self._spec.configuration.get('execution_contract', {}).get('lifecycle'))
        instance = partial
        self._install_instance(slot, instance)
        if key is not None:
            self._instance_pool.own(key, instance)
            self._resident_slots[slot] = key
        task_owner = instance if self._shared_actor is None else self._shared_actor.base
        bind_tasks(instance.target, create_task=task_owner.create_service_task)
        # Field-bound calls already validate at their original keyword boundary.
        # Other checked contracts belong to this call, not the actor state owner.
        if self._spec.kind != 'BoundMapOp':
            from demiflow.data.plan import CallableSpec
            from demiflow.data.runtime_contract import validator
            key = self._spec.configuration.get('program')
            if key is None and self._spec.implementation_ref is not None:
                key = self._spec.implementation_ref.key
            program = declaration if declaration is not None else self._services.programs[key].value
            if isinstance(program, CallableSpec) and program.runtime_contract is not None:
                target = instance.target
                if type(target) is _BoundCallable:
                    instance.validation_args = target._args
                    instance.validation_kwargs = target._kwargs
                    target = target._instance
                instance.validation = validator(target, program.runtime_contract)
        _run_astart(instance)
        if self._measured_task:
            self._admit_task_workspace(self._task_state_bytes() + self._restore_workspace_bytes())
        if self._spec.state != 'none':
            from .operator_image_budget import attempt_only_state
            from demiflow.execution.compiler_support.operator_policy import classify_operator_state
            owner = self._state_owner(instance)
            policy = classify_operator_state(owner, phase='instance')
            concurrency = 1 if self._worker_scope else self._concurrency
            if policy.mode == 'auto_json' and vars(owner) and concurrency != 1:
                raise _err('INVALID_CONTRACT', 'auto_json state requires concurrency 1; declare snapshot_state/restore_state for higher concurrency')
            if self._operator_inputs and attempt_only_state(self._spec):
                self._mark_recovery_restriction('Original callable has no resumable state')
                return
            if policy.mode == 'function' and not self._measured_task:
                state = self._snapshot_state(instance)
                if state['mode'] == 'nonrecoverable':
                    self.recovery_restriction = state['reason']
                    self._services.journal.restrict_recovery(self._occurrence)
            if policy.mode == 'unsupported':
                if self._operator_inputs:
                    raise _err('UNSUPPORTED_CAPABILITY', policy.reason or 'Operator lacks its semantic state adapter')
                self.recovery_restriction = policy.reason
                self._services.journal.restrict_recovery(self._occurrence)

    def _slot_instance(self, slot):
        slot = slot if self._worker_scope else 0
        if self._instances[slot] is None:
            self._create_instance(slot)
        return self._instances[slot]

    def _call_scope(self, slot):
        instance = self._slot_instance(slot)
        ordinal = instance.native_call_ordinal
        following = _next_control_count(ordinal, 'call ordinal')
        if instance.native_scope != self._native_scope(slot):
            raise _err('FENCED', 'Native instance scope differs from its original work')
        result = _hash_id(['dataflow-call-v3', *instance.native_scope, ordinal])
        instance.native_call_ordinal = following
        return result, ordinal

    @property
    def pending_calls(self):
        return self._calls is not None and self._calls.pending

    @property
    def physical_calls_pending(self):
        """Real admitted callbacks still own resources, excluding unstarted restore inputs."""
        return self._calls is not None and bool(self._calls.jobs)

    @property
    def business_call_activity(self):
        """Concurrent actual execution, or None for a serial caller to observe.

        False does not prove physical exit: jobs can still hold input, output,
        or permits while waiting for delivery or child cleanup.
        """
        return None if self._calls is None else self._calls.business_active

    @property
    def can_snapshot_pending(self):
        from demiflow.execution.contracts.dataflow_errors import DataflowError
        from demiflow.execution.operator_bindings.state import snapshot_ready
        from demiflow.execution.operator_bindings.checkpoint import pending_image_capability
        fact = pending_image_capability(self._spec)
        # A state-free semantic owner does not prove that an arbitrary live
        # callback has a complete, bounded invocation image.
        if not self._instances or fact is None or not fact['snapshot_pending']:
            return False
        try:
            return all(snapshot_ready(None if instance is None else self._state_owner(instance),
                                      spec=self._spec, pending=True) for instance in self._instances)
        except DataflowError as error:
            if error.code != 'UNSUPPORTED_CAPABILITY':
                raise
            # The semantic provider cannot snapshot this owner. Keep running
            # until its actual call exits; do not turn that into replay proof.
            if self.recovery_restriction is None:
                self._mark_recovery_restriction(str(error))
            return False

    @property
    def cooperative_finish(self):
        from demiflow.execution.kernels.recovery_rows import hook_owner
        return (self._recovery_rows is not None or hook_owner(self) is not None
                or bool(self._ports) and self._spec.kind != 'union')

    @property
    def recovery_waits_for_live_drain(self):
        from demiflow.execution.kernels.recovery_rows import hook_owner
        return self._shared_actor is not None and self._recovery_rows is None and hook_owner(self) is not None

    @property
    def finish_replayable(self):
        # Structural finite kernels are deterministic from the original sealed
        # inputs. A user reducer may mutate hidden state; do not manufacture a
        # replay promise for its active Python fold iterator.
        return self.cooperative_finish and self._spec.kind != 'reduce'

    @property
    def checkpoint_ready(self):
        if self._recovery_buffering or self._recovery_rows is not None and not self._recovery_rows.prepared:
            return False
        if self._finish_cursor is not None and not self.finish_replayable:
            return False
        for instance in self._instances:
            if instance is not None:
                instance.check_lifecycle()
        return not self.pending_calls or self.can_snapshot_pending

    @property
    def needs_batch_poll(self):
        """Passive admission hint for a changed batch or its actual timer.

        An unchanged partial batch was already checked for fixed membership.
        Repeatedly reserving and undoing its no-op poll would wake the runner
        forever and starve the control and saver work it is waiting for.
        """
        if (not self._batch or self._calls is not None
                and (self._calls._deferred_restore is not None or not self._calls.slots)):
            return False
        return ((self._batch_membership is not None
                 and getattr(self, '_batch_scan', None) != (id(self._batch), self._batch_ordinal, len(self._batch)))
                or self._batch_deadline is not None and self._services.clock_ms() >= self._batch_deadline)

    @property
    def checkpoint_poll_progress(self):
        """Passive semantic facts that the original poll can change.

        Output delivery, batch invocation, timer/group drainage and call END
        retirement are progress. Native futures merely becoming ready are not:
        their original pending inputs remain owned until poll consumes them.
        No snapshot, business hook or live clock is queried by this marker.
        """
        return (self._emitted, self._batch_ordinal, len(self._batch), self._batch_deadline,
            len(self._groups), self._timer_deadline, 0 if self._calls is None else len(self._calls.jobs))

    def poll_ready(self, *, allow_batch=True):
        """Check existing lifecycle/demand and whether polling can do work.

        Ready calls keep their ordinary poll, including permit admission and
        physical END retirement. Waiting kernels need no graph continuation;
        batches and groups become ready only at their original boundaries.
        This check grants no capacity and changes no semantic progress.
        """
        for instance in self._instances:
            if instance is not None:
                instance.check_lifecycle()
        if self._calls is not None:
            if self._calls.poll_ready():
                return True
            if not self._calls.pending:
                self._calls._report_demand()
        return bool(allow_batch and (self.needs_batch_poll
            or self._timer_deadline is not None and self._services.clock_ms() >= self._timer_deadline))

    def poll(self, *, allow_batch=True):
        for instance in self._instances:
            if instance is not None:
                instance.check_lifecycle()
        if self._calls is not None:
            emitted = False
            records = self._emit(self._calls.poll(max_records=1))
            try:
                for record in records:
                    emitted = True
                    yield record
            finally:
                records.close()
            if emitted:
                return
            if self._calls._deferred_restore is not None or not self._calls.slots:
                # A restored call waits for the original output-occupancy
                # control before activation. A timer must not occupy this
                # business thread waiting for its slot: that would also block
                # the control which admits it. Live full queues likewise drain
                # through ordinary polling before another timed batch starts.
                return
        ordinal = self._batch_ordinal
        if allow_batch and self._batch_membership is not None and self._batch:
            yield from self._drain_replay_batches(max_batches=1)
        if not allow_batch or self._batch_ordinal != ordinal:
            return
        if self._batch and self._batch_deadline is not None and self._services.clock_ms() >= self._batch_deadline:
            expected = self._batch_membership.expected(self._batch_ordinal) if self._batch_membership else None
            if expected is None:
                batch, tokens = self._take_batch(range(len(self._batch)))
                self._batch_deadline = None
                yield from self._invoke_batch(batch, input_tokens=tokens)
        if self._spec.kind in _STREAM_GROUP_KINDS:
            yield from self._emit(self._flush_expired_groups(max_groups=1))

    def _validate_profile(self) -> None:
        profile = self._spec.profile
        requests = getattr(profile, "requests", None)
        if not isinstance(requests, Mapping):
            raise _err("INVALID_CONTRACT", "kernel profile must declare requests")
        role = self._spec.resource_role
        if role == "gpu" and not any(a.get("type") == "gpu" and a.get("count", 0) > 0
                                    for a in requests.get("accelerators", ())):
            raise _err("RESOURCE_INFEASIBLE", "gpu role requires a gpu resource request")

    def _cleanup_on_failure(self) -> None:
        # The ordinary close path also owns partial startup. In particular a
        # failed drain must leave its original instances/inputs reachable.
        self.close(cancel=True)

    @property
    def spec(self):
        return self._spec

    def bind_relational_region(self, region):
        self._relational_region = region

    def checkpoint_region_state(self):
        return (self._image or {}).get('relational_region')

    def complete_region_member(self, emitted):
        self._emitted = emitted

    def finite_join_records(self, port, fields):
        return self._ports[port].records().for_join(fields)

    def fixed_probe_values(self, dtype):
        """Bind the closed build port to the operator's typed probe calculation."""
        from demiflow.execution.contracts.relational_region import JOIN_PROBE_WINDOW
        from demiflow.operators.relational import probe_values
        from demiflow.execution.storage.streams import materialize_row as _materialize_row

        rows = self._ports['right'].records().within_offset_budget(JOIN_PROBE_WINDOW // 192)
        if rows is None:
            return None
        field, = self._spec.configuration.get('right_on') or self._spec.configuration['on']
        return probe_values(rows, field, dtype,
            read_row=lambda record: _materialize_row(record, store=self._finite_services.store, bounds=self._finite_services.bounds, assignment=getattr(self._finite_services, 'assignment', None)),
            check_stop=self._finite_services.check_stop)

    def accepts_finite_reference(self, port):
        return (self._spec.kind != 'union' and port in self._ports
                and any(p.name == port and p.requirement == 'finite_complete' for p in self._spec.inputs))

    def adopt_finite_reference(self, port, entry):
        self._require_started()
        _check_stop(self._finite_services)
        if not self.accepts_finite_reference(port):
            raise _err('INVALID_CONTRACT', 'input port cannot borrow finite producer records')
        self._ports[port].adopt(entry)

    def input_ready(self, port):
        """Whether this original port may enter its next business callback.

        Ordered union advances only on actual preceding port EOI. The Worker
        retains future rows under the existing exchange/gap ownership.
        """
        if self._calls is not None and self._calls._deferred_restore is not None:
            return False
        if self._spec.kind != 'union' or not self._spec.configuration.get('ordered', False):
            return True
        return next((name for name in self._port_order if not self._ports[name].eoi), None) == port

    def bind_operator_inputs(self, *, state_workspace_bytes=None):
        """Bind exact input-position tracking before this kernel starts.

        The Worker supplies one original stream/ordinal token per push. The
        token remains engine metadata; business Record identity is unchanged.
        A restored image must use the same protocol and pending membership.
        """
        if self._started or self._restored or self._closed:
            raise _err('FENCED', 'Input protocol must bind before kernel start or restore')
        if state_workspace_bytes is not None:
            from .operator_image_budget import measured_operator_image
            capture_bounds = getattr(self._services, 'sealed_bounds', None) or self._services.bounds
            if (type(state_workspace_bytes) is not int
                    or not 0 < state_workspace_bytes <= capture_bounds.max_resident_bytes
                    or not measured_operator_image(self._spec)):
                raise _err('INVALID_CONTRACT', 'Measured image needs its original owner and codec window')
        self._operator_state_workspace = state_workspace_bytes
        self._operator_inputs = True

    def pending_input_tokens(self):
        """Return pending batch/call inputs at a caller-owned safe point.

        Finite and grouping ports already absorbed their inputs into semantic
        state. Pending native calls and partial business batches retain exact
        input positions, even when repeated Records share an ID or object.
        """
        if not self._operator_inputs:
            raise _err('FENCED', 'Kernel has no bound operator input protocol')
        from demiflow.execution.contracts.operator_checkpoint import decode_operator_input_tokens
        calls = () if self._calls is None else self._calls.pending_input_tokens()
        return decode_operator_input_tokens((*self._batch_input_tokens, *calls), bounds=self._services.bounds)

    # -- K018 push ----------------------------------------------------------
    def push(self, port: str, record: Record, *, input_token=None) -> Iterator[Record]:
        self._require_started()
        _check_stop(self._services)
        if self._operator_inputs:
            from demiflow.execution.contracts.operator_checkpoint import decode_operator_input_tokens
            input_token, = decode_operator_input_tokens([input_token], bounds=self._services.bounds, count=1)
            decode_operator_input_tokens((*self.pending_input_tokens(), input_token), bounds=self._services.bounds)
        elif input_token is not None:
            raise _err('FENCED', 'Input position supplied to an unbound kernel')
        kind = self._spec.kind
        if kind == 'union':
            if port not in self._ports or not self.input_ready(port) or self._ports[port].eoi:
                raise _err('INVALID_CONTRACT', 'Union input crossed its original port admission')
            from demiflow.execution.kernels.relational import union_inputs
            yield from self._emit(preserve_block(
                union_inputs((iter((record,)),), spec=self._spec, services=self._services), None))
            return
        if port in self._ports:
            self._ports[port].push(record)
            return iter(())
        if kind == "LimitOp" and self._emitted >= self._spec.configuration["limit"]:
            return
        if kind in _RECORD_CALL_KINDS:
            if self._task_rows:
                if self._calls is not None:
                    # The old serial task path rotated its owner only after the
                    # previous callback ended. A controlled one-slot queue must
                    # preserve that boundary before advancing task provenance.
                    yield from self._emit(self._calls.drain())
                record = self._task_record(record)
            if self._calls is None:
                yield from self._emit(preserve_block(invoke_unary(self._spec, record,
                    instance=self._slot_instance(0) if kind in _INSTANCE_KINDS else self._instance,
                    services=self._services, schemas=self._schemas, observe=self.observations.callback(),
                    state_bytes=self._task_state_bytes if self._measured_task else None), record.block_partition))
            else:
                yield from self._emit(self._calls.submit(lambda slot: preserve_block(invoke_unary(self._spec, record,
                    instance=self._slot_instance(slot), services=self._services, schemas=self._schemas,
                    observe=self.observations.callback(),
                    state_bytes=self._task_state_bytes if self._measured_task else None),
                    record.block_partition), scope=self._call_scope, input=record,
                    input_tokens=None if input_token is None else (input_token,)))
        elif kind in _BATCH_INSTANCE_KINDS or self._fixed_write_batch:
            yield from self._push_batch(record, input_token=input_token)
        elif kind in _STREAM_GROUP_KINDS:
            yield from self._emit(self._push_stream_group(record))
        elif kind == "RepartitionOp":
            yield from self._emit(iter((record,)))
        else:
            raise _err("INVALID_CONTRACT", "kind does not accept incremental push", kind=kind)

    def _task_record(self, record):
        # The first narrow operator numbers logical INPUT batches. Filters and
        # expansions forward that provenance, so later callbacks do not regroup
        # survivors or multiply the task count by the number of emitted rows.
        from demiflow.execution.contracts.dataflow import clone_record
        from demiflow.execution.contracts.dataflow import thaw_json
        following = _next_control_count(self._task_frontier, 'task frontier')
        if self._task_origin:
            ordinal = self._task_frontier // self._task_rows
            record = clone_record(record, source_position={**thaw_json(record.source_position),
                'dataflow_task': {'group': self._task_group, 'ordinal': ordinal}})
        else:
            position = record.source_position.get('dataflow_task')
            ordinal = position.get('ordinal') if isinstance(position, Mapping) else None
            if not isinstance(position, Mapping) or set(position) != {'group', 'ordinal'} or position.get('group') != self._task_group or type(ordinal) is not int or not 0 <= ordinal <= CONTROL_INT_MAX:
                raise _err('INVALID_CONTRACT', 'logical task provenance is absent or invalid')
        if self._task_ordinal is not None and ordinal < self._task_ordinal:
            raise _err('INVALID_CONTRACT', 'logical callback tasks arrived out of order')
        if self._task_ordinal is not None and ordinal != self._task_ordinal and self._shared_actor is None:
            if isinstance(self._instance, AsyncInstance):
                self._task_call_ordinal = self._instance.native_call_ordinal
            self._close_slot(0, self._instance)
            self._instances[0] = self._instance = None
        self._task_ordinal = ordinal
        self._task_frontier = following
        return record

    def _append_batch(self, record, *, input_token=None):
        size, update = self._batch_holding.prepare(record)
        self._admit_batch_holding(size + (256 * (len(self._batch_input_tokens) + 1) if self._operator_inputs else 0))
        self._batch_holding.commit(update)
        self._batch.append(record)
        if self._operator_inputs:
            self._batch_input_tokens.append(input_token)
        self._batch_retained_bytes = size

    def _admit_batch_holding(self, size):
        from demiflow.execution.contracts.record_codec import admit_workspace
        admit_workspace(size, self._services.bounds, resident_bytes=kernel_working_bytes(self._spec))

    def _batch_holding_for(self, records):
        # Build only the changed batch's immutable facts. The frame query is
        # constant-time and never re-walks all business bodies or old batches.
        holding = _SpoolHolding(self._services.bounds, getattr(self._services, 'native_workspace', None))
        for record in records:
            size, update = holding.prepare(record)
            self._admit_batch_holding(size)
            holding.commit(update)
        return holding

    def _replace_batch(self, records, *, invoking=False):
        batch = list(records)
        holding = self._batch_holding_for(batch)
        old_batch, old_holding = self._batch, self._batch_holding
        self._batch, self._batch_holding = batch, holding
        if invoking:
            self._invoking_batches.append((old_batch, old_holding))
        else:
            old_holding.clear()
        self._batch_retained_bytes = holding.size if batch else 0

    def _take_batch(self, indices):
        """Move selected positions and their tokens under original batch roots."""
        if (isinstance(indices, range) and indices.start == 0 and indices.step == 1
                and 0 < indices.stop <= len(self._batch)):
            # Ordinary whole/prefix batches need no per-row index/set. Keep
            # their previous allocation pattern; only tracked tokens are new.
            count = indices.stop
            batch = tuple(self._batch) if count == len(self._batch) else tuple(self._batch[:count])
            tokens = None if not self._operator_inputs else tuple(self._batch_input_tokens[:count])
            remaining_tokens = self._batch_input_tokens[count:] if self._operator_inputs else []
            self._replace_batch(self._batch[count:], invoking=True)
            self._batch_input_tokens = remaining_tokens
            return batch, tokens
        indices = tuple(indices)
        if (len(indices) > len(self._batch) or len(set(indices)) != len(indices)
                or any(type(index) is not int or not 0 <= index < len(self._batch) for index in indices)):
            raise _err('INVALID_CONTRACT', 'Batch selection differs from original positions')
        selected = set(indices)
        batch = tuple(self._batch[index] for index in indices)
        tokens = None if not self._operator_inputs else tuple(self._batch_input_tokens[index] for index in indices)
        remaining_tokens = [] if not self._operator_inputs else [
            token for index, token in enumerate(self._batch_input_tokens) if index not in selected]
        self._replace_batch([record for index, record in enumerate(self._batch) if index not in selected], invoking=True)
        self._batch_input_tokens = remaining_tokens
        return batch, tokens

    def _push_batch(self, record: Record, *, input_token=None) -> Iterator[Record]:
        bounds = self._services.bounds
        if self._batch_membership is not None and self._batch:
            yield from self._drain_replay_batches()
        expected = self._batch_membership.expected(self._batch_ordinal) if self._batch_membership else None
        if expected is not None:
            bounds = self._services.bounds
            # Reuse the original batch byte window plus bounded control slots.
            # A pathological arrival skew fails explicitly, never grows memory
            # without limit or changes the committed batch's payload/order.
            if (len(self._batch) >= self._max_batch + bounds.max_pending_events
                    or _exceeds_record_batch((*self._batch, record), self._services)):
                raise _err('BUDGET_EXCEEDED', 'native replay reorder exceeds the original batch window')
            if not self._batch:
                interval = self._spec.configuration.get('flush_interval')
                self._batch_deadline = (self._services.clock_ms() + max(1, int(float(interval)*1000))) if interval else None
            self._append_batch(record, input_token=input_token)
            yield from self._drain_replay_batches()
            return
        if self._batch and (self._batch[0].schema_ref != record.schema_ref
                            or self._batch[0].block_partition != record.block_partition):
            if expected is not None:
                raise _err('INCOMPATIBLE_HISTORY', 'Native replay batch schema or block changed')
            batch, tokens = self._take_batch(range(len(self._batch)))
            self._batch_deadline = None
            yield from self._invoke_batch(batch, input_tokens=tokens)
            expected = self._batch_membership.expected(self._batch_ordinal) if self._batch_membership else None
        if expected is not None:
            from demiflow.execution.kernels.batch_membership import member
            index=len(self._batch)
            if index >= len(expected) or member(record,self._services.bounds) != expected[index]:
                raise _err('INCOMPATIBLE_HISTORY','Native replay batch changed original record membership or payload')
        if _exceeds_record_batch((*self._batch, record), self._services):
            raise _err("BUDGET_EXCEEDED", "declared business batch exceeds max_batch_bytes")
        if not self._batch:
            interval=self._spec.configuration.get('flush_interval')
            self._batch_deadline=(self._services.clock_ms()+max(1,int(float(interval)*1000))) if interval else None
        self._append_batch(record, input_token=input_token)
        if len(self._batch) >= (len(expected) if expected is not None else self._max_batch):
            batch, tokens = self._take_batch(range(len(self._batch)))
            self._batch_deadline = None
            yield from self._invoke_batch(batch, input_tokens=tokens)

    def _drain_replay_batches(self, *, max_batches=None):
        from demiflow.execution.kernels.batch_membership import select_replay_batch
        emitted_batches = 0
        while self._batch:
            scan = (id(self._batch), self._batch_ordinal, len(self._batch))
            if getattr(self, '_batch_scan', None) == scan:
                return  # Pending records are immutable; poll need not rehash.
            expected = self._batch_membership.expected(self._batch_ordinal)
            if expected is None:
                first = self._batch[0]
                count = 0
                for record in self._batch:
                    if (count == self._max_batch or record.schema_ref != first.schema_ref
                            or record.block_partition != first.block_partition):
                        break
                    count += 1
                if count < self._max_batch and count == len(self._batch):
                    self._batch_scan = scan
                    return  # Fresh partial batch keeps its original timer.
                batch, tokens = self._take_batch(range(count))
            else:
                selected = select_replay_batch(self._batch, expected, self._services.bounds, indices=True)
                if selected is None:
                    self._batch_scan = scan
                    return
                batch, tokens = self._take_batch(selected)
            if not self._batch:
                self._batch_deadline = None
            # Leave every not-yet-emitted row in the original snapshot field,
            # including across a yield/checkpoint between completed batches.
            yield from self._invoke_batch(batch, input_tokens=tokens)
            emitted_batches += 1
            if max_batches is not None and emitted_batches >= max_batches:
                return

    def _invoke_batch(self, batch, *, input_tokens=None):
        # A suspended synchronous callback still owns the original batch even
        # after it leaves the pending queue. Unknown exit keeps those roots;
        # close retires them only after callbacks and instances really exit.
        yield from self._invoke_batch_owned(batch, input_tokens=input_tokens)
        self._release_invoking_batches()

    def _release_invoking_batches(self):
        while self._invoking_batches:
            records, holding = self._invoking_batches.pop()
            records.clear()
            holding.clear()

    def _invoke_batch_owned(self, batch, *, input_tokens=None):
        ordinal = self._batch_ordinal
        following = _next_control_count(ordinal, 'batch ordinal')
        replay = None
        if self._batch_membership is not None:
            replay = self._batch_membership.bind(ordinal,batch)
        self._batch_ordinal = following
        if self._calls is None:
            yield from self._emit(preserve_block(invoke_batch(self._spec, batch,
                instance=self._slot_instance(0) if self._adapter.requires_instance else None,
                services=self._services, schemas=self._schemas, ordinal=ordinal,
                write_selection=(replay, self._snapshot_write_selection, self._restore_write_selection)
                    if self._fixed_write_batch and self._spec.state == 'adapter' else None,
                observe=self.observations.callback(len(batch))), batch[0].block_partition))
        else:
            yield from self._emit(self._calls.submit(lambda slot: preserve_block(invoke_batch(self._spec, batch,
                instance=self._slot_instance(slot), services=self._services, schemas=self._schemas, ordinal=ordinal,
                observe=self.observations.callback(len(batch))), batch[0].block_partition), scope=self._call_scope,
                input=batch, input_tokens=input_tokens))

    def _group_limits(self):
        # Retained groups occupy the original batch/state grants; one emitted
        # row and its encoding use the original row grant. No extra allocator.
        bounds=self._services.bounds
        buffer=min(int(_cfg(self._spec,'buffer_bytes')),bounds.max_batch_bytes,
                   max(1,bounds.max_state_bytes//2))
        chunk=min(int(_cfg(self._spec,'chunk_bytes')),buffer)
        return chunk,buffer

    def _snapshot_write_selection(self):
        return dict(state=self._snapshot_state(), call_ordinal=self._instance.native_call_ordinal)

    def _restore_write_selection(self, value):
        if (type(value) is not dict or set(value) != {'state', 'call_ordinal'}
                or type(value['call_ordinal']) is not int or not 0 <= value['call_ordinal'] < 2**63):
            raise _err('CORRUPT_ARTIFACT', 'Write selection lacks its original callable progress')
        self._restore_state(value['state'])
        self._instance.native_call_ordinal = value['call_ordinal']

    def _group_row_bytes(self, row, materials=()):
        from demiflow.operators.grouping import row_size
        from demiflow.execution.contracts.record_codec import metadata_bytes
        chunk, _ = self._group_limits()
        size = row_size(row, chunk) + metadata_bytes(materials)
        if size > chunk:
            raise ValueError('Streaming group row and materials exceed chunk_bytes')
        return size

    def _push_stream_group(self, record: Record) -> Iterator[Record]:
        from demiflow.operators.relational import group_key as _group_key
        from demiflow.execution.storage.streams import materialize_row as _materialize_row
        on=tuple(_cfg(self._spec,'on'))
        max_batch=int(self._spec.configuration.get('max_batch',self._max_batch))
        row=dict(_materialize_row(record, store=self._services.store, bounds=self._services.bounds, assignment=getattr(self._services, 'assignment', None)))
        key=_group_key(row,on)
        size=self._group_row_bytes(row, record.material_refs)
        chunk,buffer=self._group_limits()
        from demiflow.operators.grouping import group_evictions, append_group
        for evicted in group_evictions(key, size, groups=self._groups, sizes=self._group_bytes,
                chunk_bytes=chunk, buffer_bytes=buffer, buffered_bytes=lambda: self._group_buffer_bytes,
                max_groups=int(_cfg(self._spec, 'max_groups'))):
            yield from self._emit_group(evicted, last=False)
        from demiflow.execution.kernels.materials import collect_material_dependencies
        # Admit the eventual output's complete dependency set before keeping
        # another member. Each original per-row set travels in the same image.
        collect_material_dependencies((*self._group_materials.get(key, ()), record.material_refs))
        added, full = append_group(row, key, size, groups=self._groups, sizes=self._group_bytes,
            bases=self._group_base, on=on, max_batch=max_batch)
        self._group_materials.setdefault(key, []).append(record.material_refs)
        self._group_buffer_bytes += added
        self._group_retained_bytes = None
        self._reset_timer()
        if full:
            yield from self._emit_group(key, last=False)
        yield from self._flush_expired_groups()

    def _reset_timer(self) -> None:
        interval = self._spec.configuration.get("flush_interval")
        if interval is not None and self._timer_deadline is None:
            self._timer_deadline = self._services.clock_ms() + max(1,int(float(interval) * 1000))

    def _flush_expired_groups(self, *, max_groups=None) -> Iterator[Record]:
        if self._timer_deadline is None:
            return
        if self._services.clock_ms() >= self._timer_deadline:
            emitted = 0
            while self._groups:
                yield from self._emit_group(next(iter(self._groups)), last=False)
                emitted += 1
                if max_groups is not None and emitted >= max_groups:
                    return  # Remaining groups and their expired timer stay owned.
            self._timer_deadline = None

    def _emit_group(self, key: str, *, last: bool) -> Iterator[Record]:
        from demiflow.execution.kernels.dataflow import _output_record, _OutputBudget

        from demiflow.operators.grouping import pop_group
        from demiflow.execution.kernels.materials import collect_material_dependencies
        work = getattr(self._services, 'work', None)
        if work is None or work.partition_id != self._partition_id:
            raise _err('FENCED', 'Group output requires its original logical work partition')
        if type(last) is not bool or key not in self._groups:
            raise _err('INVALID_CONTRACT', 'Group output requires an existing owned group')
        _next_control_count(self._emitted, 'group output cursor')
        materials = collect_material_dependencies(self._group_materials.get(key, ()))
        # The algorithm sees only this original group's bounded descriptors.
        # Keep the live maps intact until output construction and admission
        # both succeed; a failed encoding must not erase pending input/state.
        row, released = pop_group(key, groups={key: self._groups[key]},
            sizes={key: self._group_bytes[key]}, bases={key: self._group_base[key]},
            output=self._spec.configuration.get("output", "items"))
        if row is None or type(released) is not int or not 0 <= released <= self._group_buffer_bytes:
            raise _err('CORRUPT_ARTIFACT', 'Group output has invalid retained membership or bytes')
        record_id = _hash_id(["dataflow-record-v3", 'logical-work-v1', work.work_id,
                             self._occurrence, self._partition_id, "stream-group", key, self._emitted])
        out = _output_record(record_id, {"group_key": key}, row, self._emitted, self._services,
                             material_refs=materials)
        _OutputBudget(self._spec, self._services, streaming=True).charge(out)
        self._groups.pop(key)
        self._group_base.pop(key)
        self._group_bytes.pop(key)
        self._group_materials.pop(key, None)
        self._group_buffer_bytes -= released
        self._group_retained_bytes = None
        if not self._groups:
            self._timer_deadline = None
        yield out

    # -- K019 finish --------------------------------------------------------
    def finish(self, port: str, *, wait_for_calls: bool = True) -> Iterator[Record]:
        from demiflow.execution.kernels.recovery_rows import hook_owner, RecoveryRows
        if self._recovery_rows is None and hook_owner(self) is not None:
            self._recovery_rows = RecoveryRows(self)
        if self._recovery_rows is not None:
            yield from self._recovery_rows.finish(port)
        else:
            yield from self._finish_normal(port, wait_for_calls=wait_for_calls)

    def _finish_normal(self, port: str, *, wait_for_calls: bool = True) -> Iterator[Record]:
        self._require_started()
        _check_stop(self._services)
        kind = self._spec.kind
        if kind == 'union':
            if port not in self._ports:
                raise _err('INVALID_CONTRACT', 'Union finish names an unknown input port')
            self._ports[port].finish()
            return
        if port in self._ports:
            self._ports[port].finish()
            if not all(p.eoi for p in self._ports.values()):
                return iter(())
            if self._finish_cursor is None:
                self._finish_cursor = {'port': port, 'emitted': 0}
            elif self._finish_cursor['port'] != port:
                raise _err('INCOMPATIBLE_HISTORY', 'finite finish resumed on a different input port')
            yield from self._finish_complete()
            if self._skip:
                raise _err('INCOMPATIBLE_HISTORY', 'finite replay ended before the committed output frontier')
            self._finish_cursor = None
            return
        if kind in _BATCH_INSTANCE_KINDS or self._fixed_write_batch:
            if self._batch_membership is not None:
                yield from self._drain_replay_batches()
                if self._batch_membership.expected(self._batch_ordinal) is not None:
                    raise _err('INCOMPATIBLE_HISTORY', 'Native replay ended before original batch membership was complete')
            if self._batch:
                batch, tokens = self._take_batch(range(len(self._batch)))
                self._batch_deadline = None
                yield from self._invoke_batch(batch, input_tokens=tokens)
        elif kind in _STREAM_GROUP_KINDS:
            for key in list(self._groups):
                yield from self._emit(self._emit_group(key, last=True))
            self._timer_deadline = None
        if self._calls is not None:
            # The graph runner must keep polling downstream timers while an
            # upstream invocation drains. Direct kernel callers retain the
            # synchronous finish contract; the runner records the port EOI
            # and finishes the node only after pending_calls becomes false.
            outputs = self._calls.finish() if wait_for_calls else self._calls.poll(max_records=1)
            yield from self._emit(outputs)
        if self._fixed_write_batch:
            if self._adapter.finish is None:
                raise _err('INVALID_CONTRACT', 'Sealed completion barrier has no finish adapter')
            yield from self._emit(self._adapter.finish(self._spec, services=self._services,
                mode='fixed_batch', ordinal=self._batch_ordinal))

    @property
    def retained_resident_bytes(self) -> int:
        """Yield-suspended peers, excluding the current output Record itself.

        Reducer initial/current state and live merge/next-group windows are
        measured under the original grant. This is not a budget authority or
        checkpoint field; the frame codec adds it to its own output allocation.
        Private pending Records are immutable; their parent/layout index changes
        only with the batch. Private groups are measured once per mutation, preserving exact
        alias accounting. Arbitrary task state remains measured on every read.
        """
        batch_bytes = (self._batch_holding.physical_size if self._batch else 0) + sum(
            holding.physical_size for _, holding in self._invoking_batches)
        group_bytes = 0
        if self._groups:
            if self._group_retained_bytes is None:
                from demiflow.execution.contracts.record_codec import metadata_bytes
                self._group_retained_bytes = metadata_bytes((self._groups, self._group_materials,
                                                            self._group_base, self._group_bytes))
            group_bytes = self._group_retained_bytes
        finite_bytes = sum(port.physical_resident_bytes for port in self._ports.values())
        if self._recovery_rows is not None:
            finite_bytes += (self._recovery_rows.inputs.physical_resident_bytes
                             + self._recovery_rows.outputs.physical_resident_bytes)
        return (finite_bytes + self._reducer_retained_bytes + self._order_retained_bytes + batch_bytes + group_bytes
                + 256 * len(self._batch_input_tokens)
                + (0 if self._calls is None else self._calls.retained_bytes)
                + (self._task_state_bytes() if self._measured_task else 0))

    def retain_reducer_peers(self, size: int) -> None:
        self._reducer_retained_bytes = size

    def _retain_order_peers(self, size: int) -> None:
        self._order_retained_bytes = size

    def _finish_complete(self) -> Iterator[Record]:
        # This view stops pure reads/merges. Callable/actor construction and
        # its NativeRunView still use self._services for admitted-effect drain.
        services = self._finite_services
        _check_stop(services)
        region = getattr(self, '_relational_region', None)
        if region is not None:
            if self._occurrence != region.plan.exit_occurrence:
                raise _err('INVALID_CONTRACT', 'internal region member cannot execute independently')
            yield from self._emit(region.records())
            return
        kind = self._spec.kind
        if kind in ("join", "exclude_keys"):
            from demiflow.execution.kernels.relational import join_partitions

            left = self._ports[self._port_order[0]].records()
            right = self._ports[self._port_order[1]].records()
            yield from self._emit(preserve_block(join_partitions(left, right, spec=self._spec,
                services=services, retain=self.retain_reducer_peers), None))
        elif kind == "reduce":
            from demiflow.execution.kernels.relational import reduce_partition

            yield from self._emit(reduce_partition(self._ports[self._port_order[0]].records(), spec=self._spec,
                services=services,retain=self.retain_reducer_peers))
        elif kind == "groups":
            from demiflow.execution.kernels.relational import emit_groups

            yield from self._emit(emit_groups(self._ports[self._port_order[0]].records(), spec=self._spec, services=services))
        elif kind in _ORDERING_KINDS:
            from demiflow.execution.kernels.ordering import build_sort_runs, merge_sort_runs
            from demiflow.execution.kernels.block_partition import partition_records
            from demiflow.operators.block_partition import block_count
            from dataclasses import replace
            port = self._ports[self._port_order[0]]
            try:
                records = self._retain_order_iterator(port.records())
                order_iterator = None
                layout = None
                if kind == 'RandomizeBlockOrderOp':
                    from demiflow.execution.kernels.block_partition import shuffled_block_layout
                    layout = shuffled_block_layout(port.records(), spec=self._spec, services=services)
                if kind == 'RandomShuffleOp' and 'shuffle_order_version' in self._spec.configuration:
                    from demiflow.execution.kernels.shuffle_order import seeded_shuffle, shuffle_windows
                    windows = shuffle_windows(services)
                    records.close()
                    records, held = port.bounded_order_records(services, windows.input_bytes, windows.metadata_bytes)
                    self._retain_order_iterator(records)
                    windows = replace(windows, input_metadata_bytes=held)
                    order_iterator = seeded_shuffle(records, spec=self._spec, services=services,
                        windows=windows, retain=self._retain_order_peers)
                    records = self._retain_order_iterator(order_iterator)
                elif kind != 'RepartitionOp' or self._spec.configuration.get('keys'):
                    sort_spec = self._spec
                    if kind == 'RepartitionOp':
                        sort_spec = replace(sort_spec, configuration={**thaw_json(sort_spec.configuration),
                            'keys': list(sort_spec.configuration.get('keys') or ()),
                            'num_blocks': block_count(sort_spec.configuration, rows=port.count, max_partitions=self._services.bounds.max_partitions)})
                    if kind == 'SortOp' and sort_spec.configuration.get('wide_body_refs'):
                        from demiflow.execution.kernels.ordering import sort_windows, sort_with_body_references
                        records.close()
                        input_bytes, metadata_bytes, window = sort_windows(services)
                        records, held = port.bounded_order_records(services, input_bytes, metadata_bytes)
                        self._retain_order_iterator(records)
                        order_iterator = sort_with_body_references(records, spec=sort_spec, services=services,
                            rows=port.count, window=window, retain=self._retain_order_peers,
                            metadata_bytes=held + metadata_bytes)
                        records = self._retain_order_iterator(order_iterator)
                    else:
                        runs = build_sort_runs(records, spec=sort_spec, services=services)
                        self._sort_owner_refs.extend(runs)
                        records = self._retain_order_iterator(merge_sort_runs(runs, spec=sort_spec, services=services))
                if kind in ('RepartitionOp', 'RandomShuffleOp'):
                    records = partition_records(records, spec=self._spec, rows=port.count, services=services)
                elif layout is not None:
                    from demiflow.execution.kernels.block_partition import reordered_records
                    records = reordered_records(records, layout=layout, spec=self._spec)
                else:
                    records = preserve_block(records, None)
                self._retain_order_iterator(records)
                yield from self._emit(records)
            finally:
                import sys
                active = sys.exc_info()[1]
                try:
                    self._close_ordering()
                except BaseException as error:
                    if active is None or isinstance(active, GeneratorExit):
                        raise
                    active.add_note('Original sort cleanup remains pending: ' + str(error))
        elif self._adapter.finish is not None:
            port = self._ports[self._port_order[0]]
            instance = self._slot_instance(0) if self._adapter.requires_instance else None
            yield from self._emit(self._adapter.finish(self._spec, services=services,
                mode='whole', ordinal=0, finite_input=port, instance=instance,
                cursor=self._finish_cursor, schemas=self._schemas, retain=self._retain_finish_ref))
        elif kind == 'AggregateOp':
            from demiflow.execution.kernels.aggregate import finish_aggregate
            yield from self._emit(iter((finish_aggregate(self._ports['main'], spec=self._spec, services=services),)))
        else:
            raise _err("INVALID_CONTRACT", "kind has no finite-complete finish", kind=kind)

    def _retain_order_iterator(self, iterator):
        if not any(iterator is original for original in self._ordering_iterators):
            self._ordering_iterators.append(iterator)
        return iterator

    def _close_ordering(self):
        errors, remaining = [], []
        for iterator in reversed(self._ordering_iterators):
            try:
                close = getattr(iterator, 'close', None)
                if close is not None:
                    close()
            except BaseException as error:
                remaining.append(iterator)
                errors.append(error)
        self._ordering_iterators = list(reversed(remaining))
        if errors:
            self._raise_cleanup(errors)
        remaining = []
        for ref in self._sort_owner_refs:
            try:
                self._services.store.release(ref, owner='kernel-sort')
            except BaseException as error:
                remaining.append(ref)
                errors.append(error)
        self._sort_owner_refs = remaining
        if errors:
            self._raise_cleanup(errors)

    def _retain_finish_ref(self, ref):
        if ref not in self._spool_owner_refs:
            self._services.store.retain(ref, owner=_SPOOL_OWNER)
            self._spool_owner_refs.append(ref)

    def _emit(self, records: Iterator[Record]) -> Iterator[Record]:
        if self._recovery_buffering:
            yield from records
            return
        for record in records:
            if type(self._skip) is not int or not 0 <= self._skip <= CONTROL_INT_MAX:
                raise _err('CORRUPT_ARTIFACT', 'Invalid output replay cursor')
            if self._skip > 0:
                self._skip -= 1
                continue
            following = _next_control_count(self._emitted, 'output cursor')
            finish_next = (None if self._finish_cursor is None else
                           _next_control_count(self._finish_cursor['emitted'], 'finite output cursor'))
            self._emitted = following
            if self._finish_cursor is not None:
                self._finish_cursor['emitted'] = finish_next
            self.observations.hold_output(record.encoded_bytes)
            try:
                yield record
            finally:
                self.observations.release_output()

    # -- K020 snapshot ------------------------------------------------------
    def snapshot(self, *, capture_bytes=None, capture_workspace=None, capture_admit=None) -> bytes:
        """Fix semantic state at the caller's safe point; perform no storage I/O.

        The Worker owns the returned immutable bytes. Persistence may outlive
        this work and must never invoke the live kernel a second time.
        """
        # Independent capture is charged to 09's separately admitted Saver.
        # A small business window (e.g. identity Limit) does not cap that lane.
        # The bound workspace must still match exactly in _snapshot_bytes;
        # capture_admit enforces the actual live physical allowance.
        capture_bounds = ((getattr(self._services, 'sealed_bounds', None) or self._services.bounds)
            if self._operator_inputs else self._services.bounds)
        if (capture_bytes is None) != (capture_workspace is None) or capture_bytes is not None and (
                type(capture_bytes) is not int or not 0 < capture_bytes <= self._services.bounds.max_state_bytes
                or type(capture_workspace) is not int or not 0 < capture_workspace <= capture_bounds.max_resident_bytes):
            raise _err('INVALID_CONTRACT', 'Kernel capture requires its complete original image and encoding windows')
        return self._snapshot_bytes(capture_bytes=capture_bytes, capture_workspace=capture_workspace, capture_admit=capture_admit)

    def _encode_snapshot(self, image, *, maximum, capture_bytes, capture_workspace, capture_admit, admit=None):
        if capture_bytes is not None:
            maximum = min(maximum, capture_bytes)
            if getattr(self, '_operator_state_workspace', None) is not None:
                # These v3 fields already decode to the same absent defaults.
                # Keep actual worker state, timers, pending calls and the
                # call-slot permutation; omit only unused optional wrappers.
                # The private image has not escaped this capture boundary.
                for name in ('worker_states', 'worker_calls', 'batch_remaining_ms', 'aggregate_state'):
                    if image.get(name) is None:
                        image.pop(name, None)
                if image.get('inflight_calls') == []:
                    del image['inflight_calls']
                # One full admission owns the same original native parents,
                # packed tree and encoded image. No second shape pass follows.
                return state_codec.dumps(image, max_bytes=maximum,
                    occurrence=self._occurrence, workspace_bytes=capture_workspace, admit=capture_admit)
            try:
                state_codec.measure(image, max_bytes=maximum, workspace_bytes=capture_workspace)
            except Exception as exc:
                if getattr(exc, 'code', None) == 'BUDGET_EXCEEDED':
                    if self._operator_inputs:
                        raise  # A fixed image ceiling cannot improve by retrying.
                    raise _err('CAPACITY_PENDING', 'Original stable image exceeds its reserved capture subwindow') from exc
                raise
            def admit(size):
                if size > capture_workspace:
                    if self._operator_inputs:
                        raise _err('BUDGET_EXCEEDED', 'Independent image exceeds its reserved encoding window')
                    raise _err('CAPACITY_PENDING', 'Original stable image exceeds its reserved encoding subwindow')
                if capture_admit is not None:
                    capture_admit(size)
        return state_codec.dumps(image, max_bytes=maximum, occurrence=self._occurrence, admit=admit)

    def _snapshot_bytes(self, *, capture_bytes=None, capture_workspace=None, capture_admit=None):
        self._require_started()
        if not self.checkpoint_ready:
            raise _err('INVALID_CONTRACT', 'Checkpoint requires drained non-native invocations')
        state_workspace = getattr(self, '_operator_state_workspace', None)
        if state_workspace is not None and (capture_bytes is None or capture_workspace != state_workspace):
            raise _err('FENCED', 'Measured state capture lost its sealed codec window')
        detach_state = state_workspace is None
        positions = dict(output_cursor=self._emitted, batch_ordinal=self._batch_ordinal,
            call_ordinal=self._instance.native_call_ordinal if isinstance(self._instance, AsyncInstance)
                         else self._task_call_ordinal,
            worker_calls=[instance.native_call_ordinal if instance is not None else 0
                          for instance in self._instances] if self._worker_scope else None)
        if self._task_rows:
            positions['task'] = dict(batch_rows=self._task_rows, input_frontier=self._task_frontier,
                                    ordinal=self._task_ordinal, origin=self._task_origin)
        self._validate_image_positions(positions, code='BUDGET_EXCEEDED')
        calls = self._calls
        callbacks_idle = (calls is None or calls.execution_slots is None
                          or calls.execution_slots.callbacks_idle(self._occurrence))
        if calls is not None and not calls.pending and not callbacks_idle:
            # The parent may have delivered END while an actual descendant
            # still holds its permit. No pending input image represents it.
            raise _err('CAPACITY_PENDING', 'Snapshot awaits actual callback child exit')
        drained = (not (self._ports or self._batch or self._groups or self._group_base
                or self._worker_scope or self._shared_actor is not None or self._finish_cursor is not None
                or self.aggregate_state is not None or self._recovery_rows is not None
                or self._batch_deadline is not None or self._timer_deadline is not None)
            and (calls is None or not calls.pending and list(calls.slots) == [0]
                and callbacks_idle))
        # A small pure image is an optional representation, not permission to
        # omit engine state. An otherwise safe partial image uses the original
        # full codec below, within the same sealed image/capture ceilings.
        if _pure_image_spec(self._spec) and drained:
            image = {'schema_version': PURE_IMAGE_VERSION, 'kind': self._spec.kind,
                'occurrence_id': self._occurrence, 'partition_id': self._partition_id,
                'native_work_id': self._work_binding[0].work_id,
                'config_digest': _hash_id([_canonical(self._spec.configuration)]),
                'output_cursor': self._emitted, 'batch_ordinal': self._batch_ordinal,
                'call_ordinal': self._instance.native_call_ordinal if isinstance(self._instance, AsyncInstance) else self._task_call_ordinal}
            counts = [image['output_cursor'], image['batch_ordinal'], image['call_ordinal']]
            if self._task_rows:
                image['task'] = {'batch_rows': self._task_rows, 'input_frontier': self._task_frontier,
                                 'ordinal': self._task_ordinal, 'origin': self._task_origin}
                counts.extend((self._task_rows, self._task_frontier))
                if self._task_ordinal is not None:
                    counts.append(self._task_ordinal)
            if (any(type(count) is not int or not 0 <= count < 2**63 for count in counts)
                    or any(type(image[name]) is not str or len(image[name]) > 256
                           for name in ('kind', 'occurrence_id', 'partition_id'))):
                raise _err('BUDGET_EXCEEDED', 'Pure image exceeds its fixed identity/counter format')
            if self._operator_inputs:
                image['operator_inputs'] = {'version': 1, 'batch': []}
            return self._encode_snapshot(image, maximum=kernel_image_bound(self._spec, bounds=self._services.bounds),
                capture_bytes=capture_bytes, capture_workspace=capture_workspace, capture_admit=capture_admit)
        if self._measured_task:
            self._task_state_bytes(copy=True)
        if capture_bytes is not None:
            from .operator_image_budget import measured_operator_state, semantic_image_workspace
            if self._operator_inputs and detach_state and measured_operator_state(self._spec):
                copying = semantic_image_workspace(self._spec, bounds=self._services.bounds)
                if copying > capture_workspace:
                    raise _err('BUDGET_EXCEEDED', 'Semantic state lacks its original capture window')
                if capture_admit is not None:
                    capture_admit(copying)
            # The fixed tuple/list/dict descriptors are new allocations even
            # though their Record bodies stay under the original call owners.
            # Reject excessive topology before constructing that snapshot.
            calls = self._calls
            deferred = (() if calls is None or calls._deferred_restore is None
                        else calls._deferred_restore[0])
            descriptors = (len(self._batch) + len(self._groups) + len(self._group_base)
                + sum(len(group) for group in self._groups.values())
                + len(self._instances) + len(self._ports)
                + sum(len(port._refs) + len(port._pending) + 2 * len(port._borrowed)
                      for port in self._ports.values())
                + (0 if calls is None else len(calls.jobs)) + len(deferred))
            if 1024 * (descriptors + 1) > capture_workspace:
                raise _err('BUDGET_EXCEEDED' if self._operator_inputs else 'CAPACITY_PENDING',
                    'Original snapshot topology exceeds its encoding subwindow')
            if capture_admit is not None:
                capture_admit(1024 * (descriptors + 1))
        worker_states = [self._snapshot_state(instance, detach=detach_state) if instance is not None else None for instance in self._instances] if self._worker_scope else None
        completed_task = bool(self._shared_actor is None and self._task_rows and self._task_origin and self._task_frontier and self._task_frontier % self._task_rows == 0)
        image = {
            "schema_version": IMAGE_VERSION,
            "kind": self._spec.kind,
            "occurrence_id": self._occurrence,
            "partition_id": self._partition_id,
            "native_work_id": self._work_binding[0].work_id,
            "config_digest": _hash_id([_canonical(self._spec.configuration)]),
            # Worker slots already own every semantic image. The measured
            # format need not encode slot zero a second time as stage state.
            "state": None if completed_task or worker_states and not detach_state else (
                worker_states[0] if worker_states else self._snapshot_state(detach=detach_state)),
            "ports": {name: port._capture_image() for name, port in self._ports.items()},
            "batch": list(self._batch),
            "batch_ordinal": self._batch_ordinal,
            "batch_remaining_ms": (max(0,self._batch_deadline-self._services.clock_ms())
                if self._batch_deadline is not None else None),
            "groups": {key: list(value) for key, value in self._groups.items()},
            "group_base": {key: dict(value) for key, value in self._group_base.items()},
            "timer_deadline": self._timer_deadline,
            "output_cursor": self._emitted,
            "call_ordinal": self._instance.native_call_ordinal if isinstance(self._instance, AsyncInstance) else self._task_call_ordinal,
            "worker_states": worker_states,
            "worker_calls": [instance.native_call_ordinal if instance is not None else 0 for instance in self._instances] if self._worker_scope else None,
            "call_slots": list(self._calls.slots) if self._calls is not None else None,
            "inflight_calls": self._calls.snapshot() if self._calls is not None else [],
            "aggregate_state": self.aggregate_state,
        }
        region = getattr(self, '_relational_region', None)
        if self._operator_inputs:
            self.pending_input_tokens()  # Prove complete bounded membership before encoding.
            image['operator_inputs'] = {'version': 1, 'batch': list(self._batch_input_tokens)}
        if region is not None and self._occurrence == region.plan.exit_occurrence:
            image['relational_region'] = region.snapshot()
        if self._recovery_rows is not None:
            image['recovery_rows'] = self._recovery_rows.snapshot()
        if self._finish_cursor is not None:
            image['finish_cursor'] = dict(self._finish_cursor)
        if self._spec.kind in _STREAM_GROUP_KINDS:
            image['group_materials'] = {key: list(value) for key, value in self._group_materials.items()}
            image['group_remaining_ms']=(max(0,self._timer_deadline-self._services.clock_ms())
                if self._timer_deadline is not None else None)
            image['timer_deadline']=None  # Process monotonic time is not portable history.
        if self._task_rows:
            image['task'] = {'batch_rows': self._task_rows, 'input_frontier': self._task_frontier,
                             'ordinal': self._task_ordinal, 'origin': self._task_origin}
        admit = None
        if self._measured_task:
            from demiflow.execution.contracts.record_codec import metadata_bytes
            retained = self._task_state_bytes() + metadata_bytes(image)
            def admit(workspace):
                self._admit_task_workspace(retained + workspace)
        return self._encode_snapshot(image, maximum=min(self._services.bounds.max_state_bytes,
            capture_bytes if capture_bytes is not None else kernel_image_bound(self._spec, bounds=self._services.bounds)),
            capture_bytes=capture_bytes, capture_workspace=capture_workspace, capture_admit=capture_admit, admit=admit)

    def _state_owner(self, instance=None, *, retain_partial=False):
        import functools
        import inspect
        instance = instance if instance is not None else self._instance
        owner = instance.target if isinstance(instance, AsyncInstance) else instance
        while True:
            if isinstance(owner, _BoundCallable):
                owner = owner._instance
            elif isinstance(owner, _FieldCallable):
                owner = owner._fn
            elif isinstance(owner, functools.partial):
                if retain_partial:
                    return owner
                owner = owner.func
            elif inspect.ismethod(owner) or inspect.ismethodwrapper(owner):
                owner = owner.__self__
            else:
                return owner

    def _function_slots(self, instance):
        """Exact platform wrappers retain the explicit call binding state owner."""
        target = instance.target if isinstance(instance, AsyncInstance) else instance
        if isinstance(target, _BoundCallable):
            return target._instance, target._args, target._kwargs
        if isinstance(target, _FieldCallable):
            declaration = target._operation.callable
            return target._fn, declaration.call_args, declaration.call_kwargs
        return self._state_owner(instance, retain_partial=True), (), {}

    def _snapshot_state(self, instance=None, *, detach=True) -> Any:
        instance = instance if instance is not None else self._instance
        if instance is None or self._spec.state == "none":
            return None
        from .operator_image_budget import attempt_only_state
        if self._operator_inputs and attempt_only_state(self._spec):
            # The v15 action is attempt-only. Preserve actual framework/input
            # progress and output bytes through the ordinary image, explicitly
            # recording that no mutable business state was captured. Neither
            # cold recovery nor physical work parking may resume this marker.
            return {'mode': 'nonrecoverable', 'reason': 'Original callable has no resumable state'}
        owner = self._state_owner(instance)
        from demiflow.execution.operator_bindings.state import freeze_state
        return freeze_state(owner, max_bytes=self._services.bounds.max_state_bytes,
            occurrence=self._occurrence, resolve=instance.resolve,
            function_slots=lambda: self._function_slots(instance),
            mark_restriction=self._mark_recovery_restriction,
            require_recoverable=self._operator_inputs, detach=detach,
            shared_adapter=None if self._shared_actor is None else self._shared_actor.state_adapter,
            shared_binding=None if self._shared_actor is None else self._shared_actor.binding)

    # -- K021 restore -------------------------------------------------------
    def _bind_restore(self, ref, *, contribution):
        """Project the executor's authenticated contribution onto this kernel.

        This is an internal Worker handoff, not an authentication provider.
        It retains only the current work/epoch and this occurrence's exact ref.
        The body (including a pure image) cannot establish that authority.
        """
        from demiflow.execution.contracts.dataflow import CutContribution, PartitionWork
        from demiflow.execution.contracts.chunk_checkpoint import participant
        if self._operator_inputs:
            raise _err('INCOMPATIBLE_HISTORY', 'Operator checkpoint requires its own authenticated unit head')
        work = getattr(self._services, 'work', None)
        epoch = getattr(self._services, 'assignment_epoch', None)
        if (type(work) is not PartitionWork or type(contribution) is not CutContribution
                or type(epoch) is not int or not 0 < epoch <= CONTROL_INT_MAX
                or work.partition_id != self._partition_id
                or contribution.work_id != work.work_id
                or contribution.participant_id != participant(work)
                or contribution.completion_ref is not None
                or type(ref) is not ArtifactRef
                or contribution.operator_states.get(self._occurrence) != ref):
            raise _err('INCOMPATIBLE_HISTORY', 'Kernel ref lacks its current authenticated work contribution')
        binding = (work, epoch, ref)
        if self._restored and self._restore_binding != binding:
            raise _err('INCOMPATIBLE_HISTORY', 'Restored kernel cannot change its original contribution')
        self._restore_binding = binding

    def _bind_operator_restore(self, ref, *, unit, manifest, manifest_ref=None):
        """Accept 09's authenticated local head, scoped to this original work.

        This is the executor-to-kernel handoff after 13/15 selected and pinned
        the head. Neither this method nor the image body confirms a version.
        Pending positions match the selected head. A final withdrawn-demand
        head may retain inert batch members, but no executable invocation.
        """
        from demiflow.execution.contracts.dataflow import PartitionWork, thaw_json
        from demiflow.execution.contracts.operator_checkpoint import (
            decode_operator_unit, decode_operator_manifest, operator_stream_id,
        )
        bounds = self._services.bounds
        unit = decode_operator_unit(unit, bounds=bounds)
        manifest = decode_operator_manifest(manifest, bounds=bounds)
        work, epoch = self._work_binding
        if (not self._operator_inputs or type(work) is not PartitionWork
                or type(epoch) is not int or epoch <= 0
                or manifest['candidate']['unit'] != unit
                or unit['occurrence_id'] != self._occurrence or unit['partition_id'] != self._partition_id
                or unit['scope_kind'] != ('chunk' if work.chunk is not None else 'partition')
                or unit['scope_id'] != (work.work_id if work.chunk is not None else work.partition_id)
                or type(ref) is not ArtifactRef):
            raise _err('INCOMPATIBLE_HISTORY', 'Kernel ref differs from its authenticated operator head')
        if 'kernel' in manifest:
            from ..contracts.operator_checkpoint import KERNEL_MANIFEST_MEDIA
            if (type(manifest_ref) is not ArtifactRef or ref != manifest_ref
                    or ref.media_type != KERNEL_MANIFEST_MEDIA):
                raise _err('INCOMPATIBLE_HISTORY', 'Inline kernel ref differs from its authenticated head')
        elif (manifest['state_refs'].get('kernel') is None
                or ArtifactRef(**thaw_json(manifest['state_refs']['kernel'])) != ref):
            raise _err('INCOMPATIBLE_HISTORY', 'Kernel ref differs from its authenticated operator head')
        binding = (work, epoch, ref)
        if self._restored and self._restore_binding != binding:
            raise _err('INCOMPATIBLE_HISTORY', 'Restored kernel cannot replace its original local head')
        self._restore_binding = binding
        self._operator_restore_inputs = {operator_stream_id(item['stream']): item['pending']
                                         for item in manifest['inputs'] if item['pending']}
        self._operator_restore_image = manifest.get('kernel')
        self._operator_restore_withdrawn = (manifest['completion'] is not None
            and manifest['completion']['reason'] == 'demand_satisfied')

    def restore(self, ref: ArtifactRef | None) -> None:
        if self._closed:
            raise _err("INVALID_CONTRACT", "cannot restore a closed kernel")
        if ref is None:
            if self._spec.state != "none":
                raise _err("INCOMPATIBLE_HISTORY", "stateful kernel cannot restore from an empty ref")
            return
        binding = self._restore_binding
        if (binding is None or binding != (getattr(self._services, 'work', None),
                getattr(self._services, 'assignment_epoch', None), ref)):
            raise _err('INCOMPATIBLE_HISTORY', 'Kernel ref lacks its current authenticated work contribution')
        limit = self._services.bounds.max_state_bytes
        from demiflow.execution.storage.streams import read_kernel_image
        admit = None
        state_workspace = getattr(self, '_operator_state_workspace', None)
        if self._measured_task:
            retained = self._task_state_bytes()
            def admit(size):
                self._admit_task_workspace(retained + size)
        if state_workspace is not None:
            from ..contracts.record_codec import admit_workspace
            def admit(size):
                admit_workspace(size, self._services.bounds, resident_bytes=state_workspace)
        inline = getattr(self, '_operator_restore_image', None)
        if inline is not None:
            # The exact work-bound head was already read, authenticated and
            # detached by the original restore owner. Its closed pure image
            # has no Record bodies or material refs. Reuse that value instead
            # of rereading the whole manifest and encoding/decoding it again.
            from ..contracts.record_codec import admit_workspace, metadata_bytes
            from ..contracts.dataflow import thaw_json
            peak = 1024 + 3 * metadata_bytes(inline)
            admit_workspace(peak, self._services.bounds, resident_bytes=state_workspace)
            if self._measured_task:
                self._admit_task_workspace(self._task_state_bytes() + peak)
            image = thaw_json(inline)
        else:
            data = read_kernel_image(self._services.store, ref, self._services.bounds,
                                     occurrence=self._occurrence, partition=self._partition_id, admit=admit)
            if self._operator_inputs:
                from .operator_image_budget import measured_operator_state, semantic_image_workspace
                if state_workspace is not None or measured_operator_state(self._spec):
                    from ..contracts.record_codec import admit_workspace
                    admit_workspace(state_codec.image_decode_workspace(data), self._services.bounds,
                        resident_bytes=state_workspace if state_workspace is not None else
                            semantic_image_workspace(self._spec, bounds=self._services.bounds))
            if self._measured_task:
                from demiflow.execution.contracts.record_codec import raw_workspace
                self._admit_task_workspace(self._task_state_bytes() + raw_workspace(data))
            image = state_codec.loads(data, max_bytes=limit, occurrence=self._occurrence)
            del data
        if type(image) is not dict:
            raise _err('CORRUPT_ARTIFACT', 'Invalid original kernel image container')
        if image.get('schema_version') == PURE_IMAGE_VERSION:
            expected = {'schema_version', 'kind', 'occurrence_id', 'partition_id', 'config_digest',
                        'output_cursor', 'batch_ordinal', 'call_ordinal'} | ({'task'} if self._task_rows else set())
            if 'native_work_id' in image:
                expected.add('native_work_id')
            if self._operator_inputs:
                expected.add('operator_inputs')
            if (not _pure_image_spec(self._spec) or set(image) != expected
                    or any(type(image[name]) is not int or not 0 <= image[name] < 2**63
                           for name in ('output_cursor', 'batch_ordinal', 'call_ordinal'))):
                raise _err('INCOMPATIBLE_HISTORY', 'Pure image differs from its sealed drained format')
            image = {**image, 'schema_version': IMAGE_VERSION, 'state': None, 'ports': {},
                     'batch': [], 'batch_remaining_ms': None, 'groups': {}, 'group_base': {},
                     'timer_deadline': None, 'worker_states': None, 'worker_calls': None,
                     'call_slots': [0] if self._spec.configuration.get('control_declaration_id') is not None else None,
                     'inflight_calls': [], 'aggregate_state': None}
        if image.get("schema_version") != IMAGE_VERSION:
            raise _err("INCOMPATIBLE_HISTORY", "kernel image schema mismatch")
        if image.get("kind") != self._spec.kind or image.get("occurrence_id") != self._occurrence:
            raise _err("INCOMPATIBLE_HISTORY", "kernel identity mismatch on restore")
        if image.get("partition_id") != self._partition_id:
            raise _err("INCOMPATIBLE_HISTORY", "partition/route changed on restore")
        if image.get("config_digest") != _hash_id([_canonical(self._spec.configuration)]):
            raise _err("INCOMPATIBLE_HISTORY", "kernel configuration changed on restore")
        if self._started:
            prepared = self._prepare_image(image)
        else:
            self._validate_image_containers(image)
            prepared = None
        self._image = image
        self._restored = True
        if self._started:
            self._apply_image(image, prepared=prepared)

    def _restore_workspace_bytes(self):
        from demiflow.execution.contracts.record_codec import metadata_bytes
        return 0 if self._image is None else metadata_bytes(self._image)

    def _validate_image_positions(self, image, *, code='CORRUPT_ARTIFACT'):
        """Reject invalid positions before port adoption or semantic hooks."""
        def count(value):
            return type(value) is int and 0 <= value <= CONTROL_INT_MAX
        if any(not count(image.get(name)) for name in ('output_cursor', 'call_ordinal')):
            raise _err(code, 'Invalid original output or invocation cursor')
        if not count(image.get('batch_ordinal', image['call_ordinal'])):
            raise _err(code, 'Invalid native batch cursor')
        if self._worker_scope:
            calls = image.get('worker_calls')
            if type(calls) is not list or len(calls) != self._concurrency or any(not count(value) for value in calls):
                raise _err(code, 'Invalid original worker invocation cursors')
        if self._task_rows:
            task = image.get('task')
            if not isinstance(task, Mapping) or set(task) != {'batch_rows', 'input_frontier', 'ordinal', 'origin'}:
                raise _err('INCOMPATIBLE_HISTORY', 'Logical task frontier is absent')
            frontier, ordinal = task['input_frontier'], task['ordinal']
            if (not count(frontier) or type(task['batch_rows']) is not int
                    or task['batch_rows'] != self._task_rows or not 0 < task['batch_rows'] <= CONTROL_INT_MAX
                    or type(task['origin']) is not bool or task['origin'] != self._task_origin
                    or (frontier == 0 and ordinal is not None)
                    or (frontier > 0 and not count(ordinal))
                    or (self._task_origin and frontier > 0 and ordinal != (frontier - 1) // self._task_rows)):
                raise _err(code, 'Invalid logical task frontier')

    def _validate_image_containers(self, image):
        """Validate kernel-owned containers before publishing any restored state."""
        self._validate_image_positions(image)
        work_id = image.get('native_work_id')
        if work_id is None:
            if self._adapter.requires_instance or self._batch_membership is not None:
                raise _err('INCOMPATIBLE_HISTORY',
                    'Original kernel image lacks stable native work identity; start a new run')
        elif work_id != self._work_binding[0].work_id:
            raise _err('INCOMPATIBLE_HISTORY', 'Kernel native work differs from its authenticated contribution')
        required = {'state', 'ports', 'batch', 'groups', 'group_base', 'timer_deadline'}
        if (not required <= set(image) or type(image['ports']) is not dict
                or set(image['ports']) != set(self._ports)
                or type(image['batch']) is not list
                or any(type(record) is not Record for record in image['batch'])
                or type(image['groups']) is not dict or type(image['group_base']) is not dict
                or any(type(key) is not str or type(rows) is not list
                       or any(type(row) is not dict for row in rows)
                       for key, rows in image['groups'].items())
                or any(type(key) is not str or type(base) is not dict
                       for key, base in image['group_base'].items())):
            raise _err('CORRUPT_ARTIFACT', 'Invalid original kernel image containers or port membership')
        pending = image.get('inflight_calls', [])
        if type(pending) is not list or any(type(item) is not dict for item in pending):
            raise _err('CORRUPT_ARTIFACT', 'Invalid original pending invocation container')
        if self._operator_restore_withdrawn and pending:
            raise _err('INCOMPATIBLE_HISTORY', 'Final withdrawn demand cannot restore an executable invocation')
        if self._operator_inputs:
            from demiflow.execution.contracts.operator_checkpoint import decode_operator_input_tokens
            tracked = image.get('operator_inputs')
            if (type(tracked) is not dict or set(tracked) != {'version', 'batch'}
                    or type(tracked['version']) is not int or tracked['version'] != 1
                    or any('input_tokens' not in item for item in pending)):
                raise _err('INCOMPATIBLE_HISTORY', 'Kernel image lacks original input positions')
            tokens = decode_operator_input_tokens(tracked['batch'], bounds=self._services.bounds, count=len(image['batch']))
            for item in pending:
                value = item.get('input')
                addition = decode_operator_input_tokens(item['input_tokens'], bounds=self._services.bounds,
                    count=len(value) if type(value) is tuple else 1)
                if len(tokens) + len(addition) > self._services.bounds.max_pending_events:
                    raise _err('BUDGET_EXCEEDED', 'Pending image exceeds original input position window')
                tokens += addition
            decode_operator_input_tokens(tokens, bounds=self._services.bounds)
            if self._operator_restore_inputs is not None:
                from demiflow.execution.contracts.operator_checkpoint import merge_operator_ranges, operator_ranges_contain
                positions = {}
                for stream, ordinal in tokens:
                    positions.setdefault(stream, []).append((ordinal, ordinal + 1))
                positions = {stream: merge_operator_ranges(ranges, bounds=self._services.bounds)
                             for stream, ranges in positions.items()}
                if self._operator_restore_withdrawn:
                    # Canceled calls have really exited; only their unfinished
                    # positions remain in the head. Inert half-batch records
                    # may still be present, strictly inside those same ranges.
                    matches = all(operator_ranges_contain(self._operator_restore_inputs.get(stream, []),
                        ranges, bounds=self._services.bounds) for stream, ranges in positions.items())
                else:
                    matches = positions == self._operator_restore_inputs
                if not matches:
                    raise _err('INCOMPATIBLE_HISTORY', 'Kernel pending inputs differ from its confirmed local head')
        elif 'operator_inputs' in image or any('input_tokens' in item for item in pending):
            raise _err('INCOMPATIBLE_HISTORY', 'Operator input image cannot resume under a global-cut kernel')
        if any('ordinal' not in item for item in pending):
            raise _err('INCOMPATIBLE_HISTORY', 'Pending calls lack their original invocation ordinal')
        if any(type(item['ordinal']) is not int or not 0 <= item['ordinal'] <= CONTROL_INT_MAX for item in pending):
            raise _err('CORRUPT_ARTIFACT', 'Invalid original invocation ordinal')
        for item in pending:
            slot = item.get('slot')
            if type(slot) is not int or not 0 <= slot < self._concurrency:
                raise _err('CORRUPT_ARTIFACT', 'Invalid original invocation slot')
            ceiling = image['worker_calls'][slot] if self._worker_scope else image['call_ordinal']
            if (item['ordinal'] >= ceiling or item.get('scope') !=
                    _hash_id(['dataflow-call-v3', *self._native_scope(slot), item['ordinal']])):
                raise _err('INCOMPATIBLE_HISTORY', 'Pending native invocation lost its original work or ordinal')
        if image.get('aggregate_state') is not None:
            raise _err('INCOMPATIBLE_HISTORY', 'Retired partial aggregate state cannot resume computation')
        if self._worker_scope:
            states = image.get('worker_states')
            if type(states) is not list or len(states) != self._concurrency:
                raise _err('INCOMPATIBLE_HISTORY', 'Worker callable slots differ from checkpoint')
        if self._spec.kind == 'union':
            if any(type(value) is not dict
                    or set(value) != {'refs', 'pending', 'eoi', 'count', 'bytes'}
                    or value['refs'] or value['pending'] or value['count'] or value['bytes']
                    or type(value['eoi']) is not bool for value in image['ports'].values()):
                raise _err('INCOMPATIBLE_HISTORY', 'Union image differs from its original empty port state')
        if (len(image['batch']) > self._max_batch + self._services.bounds.max_pending_events
                or _exceeds_record_batch(image['batch'], self._services)):
            raise _err('BUDGET_EXCEEDED', 'restored native batch exceeds the original batch window')
        remaining = image.get('batch_remaining_ms')
        interval = self._spec.configuration.get('flush_interval')
        maximum = max(1, int(float(interval) * 1000)) if interval else None
        if image['batch'] and maximum is not None and remaining is None:
            raise _err('INCOMPATIBLE_HISTORY', 'Pending timed batch has no original relative timer evidence')
        if remaining is not None and (type(remaining) is not int or maximum is None or not 0 <= remaining <= maximum):
            raise _err('CORRUPT_ARTIFACT', 'Invalid relative batch timer')
        group_bytes = {}
        if self._spec.kind in _STREAM_GROUP_KINDS:
            remaining = image.get('group_remaining_ms')
            maximum = max(1, int(float(_cfg(self._spec, 'flush_interval')) * 1000))
            if image['groups'] and remaining is None:
                raise _err('INCOMPATIBLE_HISTORY', 'Pending stream groups have no portable timer evidence')
            if (image['timer_deadline'] is not None
                    or remaining is not None and (type(remaining) is not int or not image['groups']
                                                  or not 0 <= remaining <= maximum)):
                raise _err('CORRUPT_ARTIFACT', 'Invalid relative stream group timer')
            if set(image['groups']) != set(image['group_base']):
                raise _err('CORRUPT_ARTIFACT', 'Stream group base differs from pending groups')
            from demiflow.execution.kernels.materials import collect_material_dependencies
            materials = image.get('group_materials')
            if materials is None and image['groups']:
                raise _err('INCOMPATIBLE_HISTORY', 'Pending stream groups lack original material dependency evidence')
            materials = {} if materials is None else materials
            if (type(materials) is not dict or set(materials) != set(image['groups'])
                    or any(type(members) is not list or len(members) != len(image['groups'][key])
                           for key, members in materials.items())):
                raise _err('CORRUPT_ARTIFACT', 'Stream group materials differ from original members')
            for members in materials.values():
                collect_material_dependencies(members)
            group_bytes = {key: sum(self._group_row_bytes(row, refs)
                for row, refs in zip(rows, materials[key])) for key, rows in image['groups'].items()}
            chunk, buffer = self._group_limits()
            if (sum(group_bytes.values()) > buffer or any(value > chunk for value in group_bytes.values())
                    or len(image['groups']) > int(_cfg(self._spec, 'max_groups'))):
                raise _err('CORRUPT_ARTIFACT', 'Recovered stream groups exceed original buffer grants')
        elif image['groups'] or image['group_base'] or image['timer_deadline'] is not None:
            raise _err('CORRUPT_ARTIFACT', 'Kernel has no original streaming group state')
        cursor = image.get('finish_cursor')
        if cursor is not None:
            if (not self.finish_replayable or type(cursor) is not dict
                    or not {'port', 'emitted'} <= set(cursor) or type(cursor['port']) is not str
                    or cursor['port'] not in self._ports
                    or type(cursor['emitted']) is not int or not 0 <= cursor['emitted'] <= image['output_cursor']
                    or any(type(port) is not dict or port.get('eoi') is not True for port in image['ports'].values())):
                raise _err('INCOMPATIBLE_HISTORY', 'invalid finite output recovery frontier')
            if self._adapter.restore_finish is None and set(cursor) != {'port', 'emitted'}:
                raise _err('INCOMPATIBLE_HISTORY', 'Unknown finite output recovery fields')
        return self._batch_holding_for(image['batch']), group_bytes

    def _prepare_image(self, image):
        batch_holding, group_bytes = self._validate_image_containers(image)
        pending = image.get('inflight_calls', [])
        if pending and not self.can_snapshot_pending:
            raise _err('INCOMPATIBLE_HISTORY', 'Pending calls need row-local native recovery')
        if self._calls is not None:
            self._calls._validate_restore(pending, slots=image.get('call_slots'))
        elif pending:
            raise _err('INCOMPATIBLE_HISTORY', 'Pending calls have no invocation slots')
        recovery = None
        if 'recovery_rows' in image:
            if self._recovery_rows is not None:
                raise _err('INVALID_CONTRACT', 'Kernel already owns original recovery rows')
            from demiflow.execution.kernels.recovery_rows import RecoveryRows
            recovery = RecoveryRows(self)
            recovery.restore(image['recovery_rows'])
        # These candidates only read the image and its artifacts. They do not
        # acquire store/peer roots, so failure must not release image-owned refs.
        # All ports still use their portions of the one original finite grant.
        ports = {name: self._ports[name]._prepare_restore(snap) for name, snap in image['ports'].items()}
        return ports, recovery, batch_holding, group_bytes

    def _apply_image(self, image: Mapping[str, Any], *, prepared=None) -> None:
        ports, recovery, batch_holding, group_bytes = self._prepare_image(image) if prepared is None else prepared
        pending = image.get('inflight_calls', [])
        call_ordinal = image['call_ordinal']
        if recovery is not None:
            self._recovery_rows = recovery
        if self._task_rows:
            self._task_frontier = image['task']['input_frontier']
            self._task_ordinal = image['task']['ordinal']
            if self._shared_actor is None and not self._worker_scope:
                self._task_call_ordinal = call_ordinal
        for name, candidate in ports.items():
            self._ports[name]._install_restore(candidate)
        old_holding = self._batch_holding
        self._batch = list(image['batch'])
        self._batch_input_tokens = ([tuple(token) for token in image['operator_inputs']['batch']]
                                    if self._operator_inputs else [])
        self._batch_holding = batch_holding
        old_holding.clear()
        self._batch_retained_bytes = batch_holding.size if self._batch else 0
        self._batch_scan = None
        self._batch_ordinal = image.get('batch_ordinal', call_ordinal)
        remaining = image.get('batch_remaining_ms')
        self._batch_deadline = self._services.clock_ms() + remaining if remaining is not None else None
        self._groups = {key: list(value) for key, value in image['groups'].items()}
        self._group_retained_bytes = None
        self._group_base = {key: dict(value) for key, value in image['group_base'].items()}
        self._timer_deadline = None
        if self._spec.kind in _STREAM_GROUP_KINDS:
            remaining = image.get('group_remaining_ms')
            self._timer_deadline = self._services.clock_ms() + remaining if remaining is not None else None
            self._group_materials = {key: list(members) for key, members in (image.get('group_materials') or {}).items()}
            self._group_bytes = group_bytes
            self._group_buffer_bytes = sum(group_bytes.values())
        self._emitted = image["output_cursor"]
        completed_task = (self._task_rows and self._task_origin and self._shared_actor is None
                          and self._task_frontier > 0 and self._task_frontier % self._task_rows == 0
                          and image['state'] is None and not pending and not self._batch and not self._groups)
        if not self._worker_scope and not completed_task and (image["state"] is not None or call_ordinal):
            self._slot_instance(0)
        if isinstance(self._instance, AsyncInstance):
            self._instance.native_call_ordinal = call_ordinal
        self._skip = 0  # incremental inputs resume after the committed prefix
        self._finish_cursor = None
        cursor = image.get('finish_cursor')
        if cursor is not None:
            if self._adapter.restore_finish is not None:
                self._adapter.restore_finish(self._spec, services=self._services,
                    finite_input=self._ports[cursor['port']], cursor=cursor, retain=self._retain_finish_ref)
            self._finish_cursor = dict(cursor)
            self._skip = cursor['emitted']
        from demiflow.execution.operator_bindings.state import validate_state_image
        semantic_state = image['worker_states'][0] if self._worker_scope else image['state']
        validate_state_image(self._state_owner(self._instance), semantic_state, spec=self._spec,
            progressed=bool(self._emitted or image.get('call_ordinal') or image.get('inflight_calls')))
        adopt_state = getattr(self, '_operator_state_workspace', None) is not None
        if not self._worker_scope:
            self._restore_state(image["state"], adopt=adopt_state)
        if self._worker_scope:
            states, calls = image.get('worker_states'), image.get('worker_calls')
            if not isinstance(states, list) or not isinstance(calls, list) or len(states) != len(self._instances) or len(calls) != len(states):
                raise _err('INCOMPATIBLE_HISTORY', 'Worker callable slots differ from checkpoint')
            for slot, (state, ordinal) in enumerate(zip(states, calls)):
                if type(ordinal) is not int or ordinal < 0:
                    raise _err('CORRUPT_ARTIFACT', 'Invalid worker invocation cursor')
                if state is not None or ordinal or self._instances[slot] is not None:
                    instance = self._slot_instance(slot)
                    self._restore_state(state, instance, adopt=adopt_state)
                    instance.native_call_ordinal = ordinal

        inflight = image.get('inflight_calls', [])
        if inflight and not self.can_snapshot_pending:
            raise _err('INCOMPATIBLE_HISTORY', 'Pending calls need row-local native recovery')
        if self._calls is not None:
            def compute(slot, input):
                instance = self._slot_instance(slot)
                invoke = invoke_batch if type(input) is tuple else invoke_unary
                options = {'observe': self.observations.callback(len(input) if type(input) is tuple else 1)}
                return invoke(self._spec, input, instance=instance, services=self._services, schemas=self._schemas, **options)
            from demiflow.execution.operator_bindings.checkpoint import pending_image_capability
            self._calls.restore(inflight, slots=image.get('call_slots'), compute=compute,
                                defer=pending_image_capability(self._spec) is not None)
        elif inflight:
            raise _err('INCOMPATIBLE_HISTORY', 'Pending calls have no invocation slots')
        self._image = None

    def _restore_state(self, state: Any, instance=None, *, adopt=False) -> None:
        if self._shared_actor is not None:
            self._shared_actor.validate_restore(self._occurrence, state)
        if state is None:
            return
        mode = state["mode"]
        instance = instance if instance is not None else self._instance
        owner = self._state_owner(instance)
        if mode == "nonrecoverable":
            raise _err("INCOMPATIBLE_HISTORY", "actor state cannot resume: " + state["reason"])
        if self._measured_task and not adopt and mode in ('plain_json', 'function_slots_v1'):
            from demiflow.execution.contracts.record_codec import json_copy_workspace
            fields = state['value']['fields'] if mode == 'plain_json' else state['value']
            self._admit_task_workspace(self._restore_workspace_bytes() + self._task_state_bytes()
                                       + json_copy_workspace(fields))
        from demiflow.execution.operator_bindings.state import restore_state
        restore_state(owner, state, max_bytes=self._services.bounds.max_state_bytes,
            occurrence=self._occurrence, resolve=instance.resolve,
            function_slots=lambda: self._function_slots(instance), task_rows=self._task_rows, adopt=adopt,
            shared_adapter=None if self._shared_actor is None else self._shared_actor.state_adapter,
            shared_binding=None if self._shared_actor is None else self._shared_actor.binding)
        if self._shared_actor is not None:
            self._shared_actor.restoring(self._occurrence, state)

    def request_stop(self, reason=None):
        for instance in self._instances:
            if instance is not None:
                instance.request_stop(reason)

    # -- K022 close ---------------------------------------------------------
    def close(self, *, cancel=True, deadline=None) -> None:
        if self._closed:
            return
        self._closing = True
        if deadline is None:
            deadline = time.monotonic() + self._services.bounds.timeout_ms / 1000
        can_park = not cancel and self._started and not self.pending_calls
        for slot, instance in enumerate(self._instances):
            if instance is not None and (not can_park or slot not in self._resident_slots):
                instance.request_stop()
        if self._calls is not None:
            # A live synchronous callback can still use its actor and input.
            # A timeout keeps all of those owners for the original retry.
            self._calls.close(timeout=max(0, min(30, deadline - time.monotonic())))
        errors = []
        detached = []
        for slot, instance in enumerate(self._instances):
            if instance is None:
                continue
            try:
                if can_park and slot in self._resident_slots and not instance._stopping.is_set():
                    self._detach_slot(instance, deadline=deadline)
                    instance.check_lifecycle()
                    detached.append((slot, self._resident_slots[slot], instance))
                else:
                    self._close_slot(slot, instance, deadline=deadline)
                    self._instances[slot] = None
                    if slot == 0:
                        self._instance = None
            except BaseException as exc:
                instance.request_stop()
                errors.append(exc)
        if errors:
            # Failed detach/close has not proved that work resources are dead.
            # Do not drop input/material roots or park another work over them.
            self._raise_cleanup(errors)
        try:
            self._close_ordering()
        except BaseException as exc:
            errors.append(exc)
        if errors:
            self._raise_cleanup(errors)
        if self._recovery_rows is not None:
            try:
                self._recovery_rows.close()
                self._recovery_rows = None
            except BaseException as exc:
                errors.append(exc)
        for port in self._ports.values():
            try:
                port.release()
            except BaseException as exc:
                errors.append(exc)
        remaining_refs = []
        for ref in self._spool_owner_refs:
            try:
                self._services.store.release(ref, owner=_SPOOL_OWNER)
            except BaseException as exc:
                remaining_refs.append(ref)
                errors.append(exc)
        self._spool_owner_refs = remaining_refs
        if errors:
            self._raise_cleanup(errors)
        for slot, key, instance in detached:
            try:
                self._instance_pool.park(key, instance)
                self._instances[slot] = None
            except BaseException as exc:
                errors.append(exc)
        if errors:
            self._raise_cleanup(errors)
        self._instances.clear()
        self._private_declarations.clear()
        self._instance = None
        # Only actual exit discharges this kernel's original retained roots.
        self._batch.clear()
        self._batch_input_tokens.clear()
        self._batch_holding.clear()
        self._release_invoking_batches()
        self._batch_retained_bytes = 0
        self._groups.clear()
        self._group_retained_bytes = 0
        self._group_materials.clear()
        self._group_base.clear()
        self._group_bytes.clear()
        self._group_buffer_bytes = 0
        self._reducer_retained_bytes = 0
        self._order_retained_bytes = 0
        self._timer_deadline = None
        self._batch_deadline = None
        self._image = None
        if self._kernel_spill_store is not None:
            self._kernel_spill_store.close()
            self._kernel_spill_store = None
        self._closed = True

    @staticmethod
    def _raise_cleanup(errors):
        if len(errors) == 1:
            raise errors[0]
        raise BaseExceptionGroup('operator cleanup failed', errors)

    def _require_started(self) -> None:
        if self._closed or self._closing:
            raise _err("INVALID_CONTRACT", "kernel is closed")
        if not self._started:
            raise _err("INVALID_CONTRACT", "kernel must start before use")
