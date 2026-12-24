"""Channel-set and routing state for the v3 exchange (module C, lane X).

ChannelSetState is the single worker-local ledger for every channel the worker
owns: per-connection credit, the saved legacy sequence value, bounded buffers,
reader frontiers and EOI/seal/tombstone facts. RoutingCounters holds the
recoverable per-channel routing ordinal. Both
live in the worker's serial routing context; a lock keeps ordinal/sequence
issuance unique even if a caller overlaps sends. Mutable state is only touched
under that lock; snapshots are plain Json documents, never live objects.
"""
import threading
from collections import deque
from dataclasses import asdict
from types import MappingProxyType

from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds, CreditLease, EncodedRecord, ExchangeSpec, ProducerCompletion, thaw_json
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identifier

_MODES = frozenset({"memory_incremental", "durable_incremental", "finite_sealed"})
_ROUTINGS = frozenset({"forward", "hash", "rebalance", "broadcast", "target", "adaptive"})
_EMPTY_LEASES = MappingProxyType({})


def checkpoint_channel_template(spec, *, leases, finite_seal=None, demand_evidence=None, bounds=None):
    """Passive original scalar channel snapshot; no ChannelSetState is opened.

    The caller proves the modern one-record transfer path (no legacy enqueue
    or finite body buffer) and provides its enforced outstanding lease cap.
    A completed finite producer keeps its original seal reference; the caller
    must prove completion before enabling that material-only consumer phase.
    Includes the fields appended by snapshot_channels at actual persistence.
    """
    maximum = 2**63 - 1
    proof = {}
    if demand_evidence is not None:
        from .demand_evidence import evidence_document
        if bounds is None: raise DataflowError('INVALID_CONTRACT', 'Demand template requires original bounds')
        proof['demand_evidence'] = evidence_document(demand_evidence, bounds=bounds)
    return dict(schema='demiflow.channel_state.v8' if proof else 'demiflow.channel_state.v6', **proof, distribution=distribution_document(spec), channel_id=spec.channel_id,
        edge_id=spec.edge_id, mode=spec.mode, routing=spec.routing, route_epoch=maximum,
        sequence_next=maximum, routing_ordinal=maximum,
        readers={reader: dict(cursor=maximum, rows_left=maximum, bytes_left=maximum,
                             tombstone=False) for reader in spec.consumer_partitions},
        eoi=list(spec.producer_partitions), stopped=list(spec.producer_partitions),
        tombstone=False, buffer_bytes=0, resident_bytes=maximum, lease_bytes=maximum,
        leases=[dict(operation_id=f'{index:064x}', reader_id=max(spec.consumer_partitions, key=len),
                     rows=maximum, size_bytes=maximum) for index in range(leases)],
        buffer_segment=None, seal_ref=finite_seal, cut_id='f' * 64, plan_revision=maximum)


def distribution_document(spec):
    """The exact neutral Distribution value of the original sealed channel."""
    return None if spec.distribution is None else thaw_json(asdict(spec.distribution))


def _ident(value, label):
    try:
        return identifier(value)
    except RecoveryContractError as exc:
        raise DataflowError("INVALID_CONTRACT", label + " is not a valid identifier") from exc


def _nonneg_int(value, label):
    if type(value) is not int or value < 0:
        raise DataflowError("INVALID_CONTRACT", label + " must be a nonnegative int")
    return value


class RoutingCounters:
    """Recoverable per-channel routing ordinals bound to one route epoch.

    The constructor copies the input mapping so a caller cannot keep mutating
    the ledger afterwards; next_ordinal hands out strictly increasing values
    and is included in every cut snapshot so a resumed run continues the same
    rebalance suffix instead of restarting from zero.
    """

    __slots__ = ("_values", "_route_epoch", "_lock")

    def __init__(self, *, values, route_epoch):
        _nonneg_int(route_epoch, "route_epoch")
        if not isinstance(values, dict) and not hasattr(values, "items"):
            raise DataflowError("INVALID_CONTRACT", "routing values must be a mapping")
        copied = {}
        for channel_id, ordinal in values.items():
            _ident(channel_id, "routing channel_id")
            copied[channel_id] = _nonneg_int(ordinal, "routing ordinal")
        self._values = copied
        self._route_epoch = route_epoch
        self._lock = threading.Lock()

    @property
    def route_epoch(self):
        return self._route_epoch

    def values(self):
        with self._lock:
            return dict(self._values)

    def current_ordinal(self, channel_id):
        """Query a bound original channel without copying all routing state."""
        with self._lock:
            if channel_id not in self._values:
                raise DataflowError('FENCED', 'routing channel is not bound to its original ledger')
            return self._values[channel_id]

    def restore_operator_prefix(self, channel_id, through):
        """Install an authenticated independent prefix before first routing.

        The original ledger remains the only ordinal owner. Its live counter
        cannot be rewound or replaced by a second recovery implementation.
        """
        _nonneg_int(through, 'independent routing prefix')
        with self._lock:
            if channel_id not in self._values or self._values[channel_id] != 0:
                raise DataflowError('FENCED', 'Independent routing cannot overwrite an active original channel')
            self._values[channel_id] = through

    def next_ordinal(self, channel_id):
        _ident(channel_id, "routing channel_id")
        with self._lock:
            current = self._values.get(channel_id, 0)
            self._values[channel_id] = current + 1
            return current


class ChannelSetState:
    """One credit owner per (channel, reader) connection over bounded tables.

    Tables are sized against Bounds up front (channels <= max_edges, readers
    per channel <= max_partitions); every lookup is O(1) and buffers are
    bounded deques, so no operation scans full history. The routing ledger is
    bound once by open_channels/restore_channels (bind_routing); snapshot and
    restore move plain Json documents, never live carriers or locks.
    """

    __slots__ = (
        "specs", "bounds", "route_epoch", "routing",
        "_channels", "_readers", "_leases", "_lease_bytes",
        "_resident_bytes", "_carriers", "_closed", "_close_reason", "_lock",
        "_restored_channels", "_active_channels",
    )

    def __init__(self, specs, *, bounds):
        if not isinstance(bounds, Bounds):
            raise DataflowError("INVALID_CONTRACT", "bounds must be a Bounds declaration")
        if not isinstance(specs, tuple):
            raise DataflowError("INVALID_CONTRACT", "specs must be a tuple of ExchangeSpec")
        if len(specs) > bounds.max_edges:
            raise DataflowError("BUDGET_EXCEEDED", "channel count exceeds max_edges")
        channels = {}
        readers = {}
        epochs = set()
        for spec in specs:
            if not isinstance(spec, ExchangeSpec):
                raise DataflowError("INVALID_CONTRACT", "spec must be an ExchangeSpec")
            if spec.chunk_domain_id is not None:
                raise DataflowError("INVALID_CONTRACT", "chunk-domain work cannot open ordinary channels")
            _ident(spec.channel_id, "channel_id")
            if spec.channel_id in channels:
                raise DataflowError("INVALID_CONTRACT", "duplicate channel_id")
            if spec.mode not in _MODES:
                raise DataflowError("INVALID_CONTRACT", "unsupported exchange mode")
            if spec.routing not in _ROUTINGS:
                raise DataflowError("INVALID_CONTRACT", "unsupported routing kind")
            if not spec.producer_partitions:
                raise DataflowError("INVALID_CONTRACT", "channel has no producer partition")
            if not spec.consumer_partitions:
                raise DataflowError("INVALID_CONTRACT", "channel has no reader")
            if len(set(spec.consumer_partitions)) != len(spec.consumer_partitions):
                raise DataflowError("INVALID_CONTRACT", "duplicate reader partition")
            if len(spec.consumer_partitions) > bounds.max_partitions:
                raise DataflowError("BUDGET_EXCEEDED", "reader count exceeds max_partitions")
            if len(set(spec.producer_partitions)) != len(spec.producer_partitions):
                raise DataflowError("INVALID_CONTRACT", "duplicate producer partition")
            if len(spec.producer_partitions) > bounds.max_partitions:
                raise DataflowError("BUDGET_EXCEEDED", "producer count exceeds max_partitions")
            _nonneg_int(spec.route_epoch, "route_epoch")
            _nonneg_int(spec.credit_rows, "credit_rows")
            _nonneg_int(spec.credit_bytes, "credit_bytes")
            _nonneg_int(spec.storage_bytes, "storage_bytes")
            if spec.mode == "finite_sealed":
                if spec.storage_bytes <= 0 or not spec.scope_id:
                    raise DataflowError("INVALID_CONTRACT",
                                        "finite_sealed needs storage budget and scope_id")
            elif spec.credit_rows <= 0 or spec.credit_bytes <= 0:
                raise DataflowError("INVALID_CONTRACT",
                                    "incremental channels need positive credit windows")
            epochs.add(spec.route_epoch)
            buffer_cap = spec.storage_bytes if spec.mode == "finite_sealed" else spec.credit_bytes
            channels[spec.channel_id] = {
                "spec": spec,
                # Preserve the legacy recovery field without reviving its
                # retired issuer or depending on a codec's private state.
                "sequence_next": 0,
                "buffer": deque(),
                "buffer_bytes": 0,
                "buffer_cap": buffer_cap,
                "eoi": {},
                "seal_ref": None,
                "tombstone": None,
                "completions": {},
                "stopped": set(),
            }
            # Credit is sealed once by the planner. A reader or validator's
            # local workspace cannot redefine that conserved connection total.
            # reserve/enqueue still enforce this instance's resident budget.
            reader_bytes = spec.credit_bytes
            for reader_id in spec.consumer_partitions:
                _ident(reader_id, "reader_id")
                readers[(spec.channel_id, reader_id)] = {
                    "rows_total": spec.credit_rows,
                    "bytes_total": reader_bytes,
                    "rows_left": spec.credit_rows,
                    "bytes_left": reader_bytes,
                    "cursor": -1,
                    "tombstone": None,
                }
        if len(epochs) > 1:
            raise DataflowError("INVALID_CONTRACT", "channels disagree on route_epoch")
        self.specs = specs
        self.bounds = bounds
        self.route_epoch = next(iter(epochs)) if epochs else 0
        self.routing = None
        self._channels = channels
        self._readers = readers
        self._leases = _EMPTY_LEASES
        self._lease_bytes = 0
        self._resident_bytes = 0
        self._carriers = []
        self._restored_channels = set()
        self._active_channels = set()
        self._closed = False
        self._close_reason = None
        self._lock = threading.RLock()

    # -- assembly surface -------------------------------------------------
    def bind_routing(self, counters):
        if not isinstance(counters, RoutingCounters):
            raise DataflowError("INVALID_CONTRACT", "routing must be a RoutingCounters ledger")
        if counters.route_epoch != self.route_epoch:
            raise DataflowError("FENCED", "routing ledger belongs to another route_epoch")
        with self._lock:
            if self.routing is not None:
                raise DataflowError("INVALID_CONTRACT", "routing ledger already bound")
            with counters._lock:
                if not set(counters._values) <= set(self._channels):
                    raise DataflowError('FENCED', 'routing ledger contains an unbound channel')
                for channel_id in self._channels:
                    counters._values.setdefault(channel_id, 0)
            self.routing = counters

    def add_carrier(self, carrier):
        if not callable(getattr(carrier, "close", None)):
            raise DataflowError("INVALID_CONTRACT", "carrier must expose close()")
        with self._lock:
            if self._closed:
                raise DataflowError("FENCED", "cannot attach a carrier to a closed channel set")
            if any(item is carrier for item in self._carriers):
                return
            if len(self._carriers) >= self.bounds.max_edges:
                raise DataflowError("BUDGET_EXCEEDED", "carrier count exceeds max_edges")
            self._carriers.append(carrier)

    @property
    def closed(self):
        return self._closed

    @property
    def resident_bytes(self):
        with self._lock:
            return self._resident_bytes + self._credit_metadata_bytes()

    @property
    def buffered_bytes(self):
        """Outstanding encoded bodies, distinct from the ledger allocation."""
        with self._lock:
            return self._resident_bytes

    def _credit_metadata_bytes(self, extra=None, *, leases=None):
        """Actual lease descriptions; their logical byte credit is not a body.

        Payload storage belongs to the original peer/frame or durable owner.
        This ledger owns only its bounded descriptions and its legacy encoded
        buffer. The same logical size survives a snapshot without becoming an
        in-memory allocation on restore.
        """
        import sys
        from demiflow.execution.contracts.record_codec import metadata_bytes
        from ..contracts.control_memory import owned_control_memory
        evidence = tuple(ch['demand_evidence'] for ch in self._channels.values() if 'demand_evidence' in ch)
        demand_bytes = owned_control_memory(evidence, maximum=self.bounds.max_resident_bytes) if evidence else 0
        ledger = self._leases if leases is None else leases
        if not ledger and extra is None:
            return demand_bytes  # Evidence remains resident even without credit descriptions.
        values = tuple(ledger.values()) + (() if extra is None else (extra,))
        # Reserve a bounded dictionary slot before insertion; never allocate
        # a shadow lease table merely to discover its capacity.
        table_bytes = (sys.getsizeof(ledger) if extra is None else
                       max(sys.getsizeof(ledger), 256 + 64 * len(values)))
        fields = tuple(vars(value) for value in values)
        return (demand_bytes + table_bytes + sum(sys.getsizeof(value) for value in values)
                + metadata_bytes(fields) - sys.getsizeof(fields))

    def can_reserve_descriptions(self, requests):
        """Passive physical preflight for closed future lease descriptions.

        Logical payload bytes remain connection credit; durable references do
        not allocate that payload in this bookkeeping table.
        """
        import sys
        from demiflow.execution.contracts.record_codec import metadata_bytes
        with self._lock:
            if len(self._leases) + len(requests) > self.bounds.max_pending_events:
                return False
            projected = tuple(self._leases.values()) + tuple(CreditLease(
                operation_id=f'{index:064x}', channel_id=channel, reader_id=reader,
                rows=rows, size_bytes=size) for index, (channel, reader, rows, size) in enumerate(requests))
            fields = tuple(vars(value) for value in projected)
            table = max(sys.getsizeof(self._leases), 256 + 64 * len(projected))
            metadata = table + sum(sys.getsizeof(value) for value in projected)
            metadata += metadata_bytes(fields) - sys.getsizeof(fields)
            return self._resident_bytes + metadata + self._credit_metadata_bytes(leases={}) <= self.bounds.max_resident_bytes

    def channel_ids(self):
        return tuple(self._channels)

    def spec(self, channel_id):
        with self._lock:
            channel = self._channels.get(channel_id)
        if channel is None:
            raise DataflowError("INVALID_CONTRACT", "unknown channel_id")
        return channel["spec"]

    def _channel(self, channel_id):
        channel = self._channels.get(channel_id)
        if channel is None:
            raise DataflowError("INVALID_CONTRACT", "unknown channel_id")
        return channel

    def _reader(self, channel_id, reader_id):
        reader = self._readers.get((channel_id, reader_id))
        if reader is None:
            raise DataflowError("INVALID_CONTRACT", "reader is not a connection of this channel")
        return reader

    def _open_channel(self, channel_id):
        if self._closed:
            raise DataflowError("FENCED", "channel set is closed: " + str(self._close_reason))
        channel = self._channel(channel_id)
        if channel["tombstone"] is not None:
            raise DataflowError("CANCELLED", "channel is cancelled: " + channel["tombstone"])
        return channel

    # -- sequence / buffer ------------------------------------------------
    def next_sequence(self, channel_id):
        with self._lock:
            return self._channel(channel_id)["sequence_next"]

    def enqueue(self, channel_id, sequence, encoded):
        _nonneg_int(sequence, "buffer sequence")
        if (not isinstance(encoded, EncodedRecord) or sequence != encoded.sequence
                or encoded.encoded_bytes <= 0):
            raise DataflowError("INVALID_CONTRACT", "buffer needs the original EncodedRecord sequence")
        if encoded.data is not None and len(encoded.data) != encoded.encoded_bytes:
            raise DataflowError("INVALID_CONTRACT", "buffer record size differs from its encoded bytes")
        if encoded.ref is not None and encoded.ref.size_bytes != encoded.encoded_bytes:
            raise DataflowError("INVALID_CONTRACT", "buffer record size differs from its artifact")
        with self._lock:
            channel = self._open_channel(channel_id)
            size = encoded.encoded_bytes
            if size > min(channel["buffer_cap"], self.bounds.max_resident_bytes):
                raise DataflowError("BUDGET_EXCEEDED", "record can never fit the sealed buffer window")
            if channel["buffer_bytes"] + size > channel["buffer_cap"]:
                raise DataflowError("CAPACITY_PENDING", "channel buffer is full", retryable=True)
            if self._resident_bytes + self._credit_metadata_bytes() + size > self.bounds.max_resident_bytes:
                raise DataflowError("CAPACITY_PENDING", "resident window is full", retryable=True)
            channel["buffer"].append((sequence, encoded))
            channel["buffer_bytes"] += size
            self._resident_bytes += size
            self._active_channels.add(channel_id)

    def drain_buffer(self, channel_id):
        with self._lock:
            channel = self._channel(channel_id)
            items = tuple(channel["buffer"])
            channel["buffer"].clear()
            self._resident_bytes -= channel["buffer_bytes"]
            channel["buffer_bytes"] = 0
            return items

    def buffer_items(self, channel_id):
        with self._lock:
            return tuple(self._channel(channel_id)["buffer"])

    # -- credit -----------------------------------------------------------
    def reserve(self, channel_id, reader_id, *, rows, size_bytes, operation_id):
        _ident(operation_id, "operation_id")
        if type(rows) is not int or rows <= 0:
            raise DataflowError("INVALID_CONTRACT", "credit rows must be positive")
        _nonneg_int(size_bytes, "credit size_bytes")
        with self._lock:
            channel = self._open_channel(channel_id)
            reader = self._reader(channel_id, reader_id)
            if reader["tombstone"] is not None:
                raise DataflowError("CANCELLED", "reader is cancelled: " + reader["tombstone"])
            existing = self._leases.get(operation_id)
            if existing is not None:
                if (existing.channel_id != channel_id or existing.reader_id != reader_id
                        or existing.rows != rows or existing.size_bytes != size_bytes):
                    raise DataflowError("INVALID_CONTRACT",
                                        "operation_id already reserved different credit")
                return existing
            if size_bytes > reader["bytes_total"] or rows > reader["rows_total"]:
                raise DataflowError("BUDGET_EXCEEDED",
                                    "record exceeds the credit window and can never be admitted")
            if len(self._leases) >= self.bounds.max_pending_events:
                raise DataflowError("CAPACITY_PENDING", "outstanding credit ledger is full", retryable=True)
            lease = CreditLease(operation_id=operation_id, channel_id=channel_id,
                                reader_id=reader_id, rows=rows, size_bytes=size_bytes)
            if self._credit_metadata_bytes(lease, leases=_EMPTY_LEASES) > self.bounds.max_resident_bytes:
                raise DataflowError("BUDGET_EXCEEDED", "credit description can never be admitted by the resident window")
            metadata = self._credit_metadata_bytes(lease)
            if (reader["rows_left"] < rows or reader["bytes_left"] < size_bytes
                    or self._resident_bytes + metadata > self.bounds.max_resident_bytes):
                raise DataflowError("CAPACITY_PENDING",
                                    "credit window exhausted; wait within the deadline",
                                    retryable=True)
            reader["rows_left"] -= rows
            reader["bytes_left"] -= size_bytes
            self._lease_bytes += size_bytes
            if self._leases is _EMPTY_LEASES:
                self._leases = {}
            self._leases[operation_id] = lease
            self._active_channels.add(channel_id)
            return lease

    def release(self, lease):
        """Return credit only after the downstream confirmation (never before)."""
        if not isinstance(lease, CreditLease):
            raise DataflowError("INVALID_CONTRACT", "release needs a CreditLease")
        with self._lock:
            existing = self._leases.get(lease.operation_id)
            if existing is None:
                return
            if existing != lease:
                raise DataflowError("INVALID_CONTRACT", "lease does not match the reservation")
            reader = self._reader(lease.channel_id, lease.reader_id)
            if (reader["rows_left"] + lease.rows > reader["rows_total"]
                    or reader["bytes_left"] + lease.size_bytes > reader["bytes_total"]):
                raise DataflowError("INVALID_CONTRACT", "release would exceed the original connection grant")
            reader["rows_left"] += lease.rows
            reader["bytes_left"] += lease.size_bytes
            self._lease_bytes -= lease.size_bytes
            del self._leases[lease.operation_id]
            if not self._leases:
                self._leases = _EMPTY_LEASES  # Drop the retired allocation itself.

    def outstanding_leases(self):
        with self._lock:
            return tuple(self._leases.values())

    # -- reader frontier / lifecycle facts --------------------------------
    # The persisted cursor is a historical decoded field, not a live
    # reclamation authority. Actual consumption is the original stream/block
    # coverage in the Worker boundary and its confirmed checkpoint receipt.
    def reader_credit(self, channel_id, reader_id):
        with self._lock:
            reader = self._reader(channel_id, reader_id)
            return {"rows_left": reader["rows_left"], "bytes_left": reader["bytes_left"],
                    "rows_total": reader["rows_total"], "bytes_total": reader["bytes_total"]}

    def live_credit(self, channel_id, reader_id):
        """Return a routing hint (rows, bytes) or None for a cancelled reader."""
        with self._lock:
            reader = self._reader(channel_id, reader_id)
            if reader['tombstone'] is None:
                return reader['rows_left'], reader['bytes_left']

    def cancel_reader(self, channel_id, reader_id, reason):
        if not isinstance(reason, str):
            raise DataflowError("INVALID_CONTRACT", "cancel reason must be a string")
        with self._lock:
            reader = self._reader(channel_id, reader_id)
            reader["tombstone"] = reason
            self._active_channels.add(channel_id)

    def cancel_channel(self, channel_id, reason):
        if not isinstance(reason, str):
            raise DataflowError("INVALID_CONTRACT", "cancel reason must be a string")
        with self._lock:
            channel = self._channel(channel_id)
            channel["tombstone"] = reason
            self._active_channels.add(channel_id)
            for reader_id in channel["spec"].consumer_partitions:
                self._readers[(channel_id, reader_id)]["tombstone"] = reason

    def reader_tombstone(self, channel_id, reader_id):
        with self._lock:
            return self._reader(channel_id, reader_id)["tombstone"]

    def mark_eoi(self, channel_id, partition_id):
        with self._lock:
            channel = self._channel(channel_id)
            if partition_id not in channel["spec"].producer_partitions:
                raise DataflowError("INVALID_CONTRACT", "EOI from a non-producer partition")
            channel["eoi"][partition_id] = True
            self._active_channels.add(channel_id)

    def eoi_partitions(self, channel_id):
        with self._lock:
            return tuple(sorted(self._channel(channel_id)["eoi"]))

    def mark_output_stopped(self, channel_id, partition_id):
        """Record the original producer's stopped tail independently from EOF."""
        with self._lock:
            channel = self._channel(channel_id)
            if partition_id not in channel["spec"].producer_partitions:
                raise DataflowError("FENCED", "Stopped output belongs to another producer")
            channel["stopped"].add(partition_id)
            self._active_channels.add(channel_id)

    def register_completion(self, channel_id, completion):
        with self._lock:
            channel = self._channel(channel_id)
            if (not isinstance(completion, ProducerCompletion)
                    or completion.partition_id not in channel["spec"].producer_partitions
                    or completion.generation != channel["spec"].route_epoch):
                raise DataflowError("INVALID_CONTRACT", "completion differs from the sealed producer generation")
            previous = channel["completions"].get(completion.partition_id)
            if previous is not None and previous != completion:
                raise DataflowError("INVALID_CONTRACT", "conflicting original producer completion")
            channel["completions"][completion.partition_id] = completion
            self._active_channels.add(channel_id)

    def completions(self, channel_id):
        with self._lock:
            return dict(self._channel(channel_id)["completions"])

    def set_seal(self, channel_id, ref):
        from demiflow.execution.exchange.dataflow_channels import SEAL_MEDIA_TYPE
        with self._lock:
            channel = self._channel(channel_id)
            if (not isinstance(ref, ArtifactRef) or ref.media_type != SEAL_MEDIA_TYPE
                    or channel["spec"].mode != "finite_sealed" or not channel["spec"].scope_id):
                raise DataflowError("INVALID_CONTRACT", "seal requires an original finite scope artifact")
            if channel["seal_ref"] is not None and channel["seal_ref"] != ref:
                raise DataflowError("INVALID_CONTRACT", "cannot replace the original finite scope seal")
            channel["seal_ref"] = ref
            self._active_channels.add(channel_id)

    def seal_ref(self, channel_id):
        with self._lock:
            return self._channel(channel_id)["seal_ref"]

    # -- cut snapshot document (plain Json, no live objects) ---------------
    def restore_channel(self, channel_id, doc):
        """Apply one saved channel document: sequence frontier, reader windows,
        lifecycle facts and outstanding leases. Credit is restored as recorded
        (never re-granted); buffered data is re-enqueued separately by X009."""
        with self._lock:
            channel = self._channel(channel_id)
            if (self._closed or channel_id in self._restored_channels
                    or channel_id in self._active_channels):
                raise DataflowError("FENCED", "cannot restore over a closed, restored or active channel")
            from demiflow.execution.exchange.dataflow_channels import _validate_completion_state, channel_producer_completions
            if type(doc) is not dict:
                raise DataflowError("CORRUPT_ARTIFACT", "saved channel must be a document")
            _validate_completion_state({"buffer_segment": None, "seal_ref": None, **doc}, channel["spec"], self.bounds)
            completions = channel_producer_completions(doc)
            from .demand_evidence import read_evidence
            demand = read_evidence(doc['demand_evidence'], bounds=self.bounds) if 'demand_evidence' in doc else None
            if any(item.partition_id not in channel["spec"].producer_partitions
                   or item.generation != channel["spec"].route_epoch for item in completions):
                raise DataflowError("CORRUPT_ARTIFACT", "restored completion differs from its original producer generation")
            projected = dict(self._leases)
            for lease_doc in doc["leases"]:
                lease = CreditLease(channel_id=channel_id, **lease_doc)
                if lease.operation_id in projected:
                    raise DataflowError("CORRUPT_ARTIFACT", "saved channels repeat an original operation")
                projected[lease.operation_id] = lease
            if len(projected) > self.bounds.max_pending_events:
                raise DataflowError("BUDGET_EXCEEDED", "restored credit descriptions exceed the shared slot window")
            from ..contracts.control_memory import owned_control_memory
            demand_bytes = 0 if demand is None else owned_control_memory(demand, maximum=self.bounds.max_resident_bytes)
            if self._resident_bytes + self._credit_metadata_bytes(leases=projected) + demand_bytes > self.bounds.max_resident_bytes:
                raise DataflowError("BUDGET_EXCEEDED", "restored credit descriptions exceed the original resident window")
            # All validation and prospective allocation precede the first write.
            channel["sequence_next"] = doc["sequence_next"]
            spec = channel["spec"]
            for reader_id in spec.consumer_partitions:
                saved = doc["readers"][reader_id]
                reader = self._readers[(channel_id, reader_id)]
                reader["cursor"] = saved["cursor"]
                reader["rows_left"] = saved["rows_left"]
                reader["bytes_left"] = saved["bytes_left"]
                reader["tombstone"] = saved["tombstone"]
            channel["eoi"] = {partition: True for partition in doc["eoi"]}
            channel["stopped"] = set(doc.get("stopped", ()))
            if demand is not None: channel["demand_evidence"] = demand
            channel["tombstone"] = doc["tombstone"]
            channel["completions"] = {item.partition_id: item for item in completions}
            self._leases = projected or _EMPTY_LEASES
            self._lease_bytes = sum(lease.size_bytes for lease in projected.values())
            self._restored_channels.add(channel_id)

    def record_demand_evidence(self, evidence):
        """Keep authenticated R4 facts in these original channels before snapshotting.

        09 passes the current authorization's flat origins/demand_edges. A
        channel stores its complete supporting proof, including downstream
        hops; this method does not authenticate the caller or authorize a stop.
        """
        from .demand_evidence import freeze_evidence, merge_evidence, evidence_document
        from ..contracts.record_codec import admit_workspace, metadata_structure_bound
        from ..contracts.recovery_contract import document
        evidence = freeze_evidence(evidence, bounds=self.bounds)
        with self._lock:
            if self._closed:
                raise DataflowError('FENCED', 'Cannot install demand proof on closed channels')
            staged = {}
            for channel_id in self.channel_ids():
                channel = self._channel(channel_id); spec = channel['spec']
                direct = [e for e in evidence['demand_edges'] if e['stream']['edge_id'] == spec.edge_id]
                if not direct: continue
                from .streams import exchange_stream_targets
                if any(e['stream']['route_epoch'] != spec.route_epoch or e['stream']['target_partition'] not in
                       exchange_stream_targets(spec, e['stream']['producer_partition']) for e in direct):
                    raise DataflowError('FENCED', 'Demand evidence changed the original channel route')
                prior = channel.get('demand_evidence')
                staged[channel_id] = merge_evidence((prior, evidence) if prior is not None else (evidence,), bounds=self.bounds)
            documents = [evidence_document(staged.get(key, ch.get('demand_evidence')), bounds=self.bounds)
                for key, ch in self._channels.items() if key in staged or ch.get('demand_evidence') is not None]
            document(documents, maximum=min(self.bounds.max_state_bytes, self.bounds.max_control_bytes))
            admit_workspace(4 * metadata_structure_bound(documents), self.bounds, retained=self.resident_bytes)
            for key, value in staged.items(): self._channel(key)['demand_evidence'] = value

    def snapshot_document(self, channel_id):
        with self._lock:
            channel = self._channel(channel_id)
            spec = channel["spec"]
            readers = {}
            for reader_id in spec.consumer_partitions:
                reader = self._readers[(channel_id, reader_id)]
                readers[reader_id] = {
                    "cursor": reader["cursor"],
                    "rows_left": reader["rows_left"],
                    "bytes_left": reader["bytes_left"],
                    "tombstone": reader["tombstone"],
                }
            ordinal = self.routing.values().get(channel_id, 0) if self.routing is not None else 0
            from .demand_evidence import evidence_document
            demand = channel.get("demand_evidence")
            return {
                "schema": "demiflow.channel_state.v8" if demand is not None else "demiflow.channel_state.v6",
                **({"demand_evidence": evidence_document(demand, bounds=self.bounds)} if demand is not None else {}),
                "distribution": distribution_document(spec),
                "channel_id": channel_id,
                "edge_id": spec.edge_id,
                "mode": spec.mode,
                "routing": spec.routing,
                "route_epoch": spec.route_epoch,
                "sequence_next": channel["sequence_next"],
                "routing_ordinal": ordinal,
                "readers": readers,
                "eoi": sorted(channel["eoi"]),
                **({"stopped": sorted(channel["stopped"])} if channel["stopped"] else {}),
                "tombstone": channel["tombstone"],
                "buffer_bytes": channel["buffer_bytes"],
                "resident_bytes": self._resident_bytes,
                "lease_bytes": self._lease_bytes,
                "leases": [
                    {"operation_id": lease.operation_id, "reader_id": lease.reader_id,
                     "rows": lease.rows, "size_bytes": lease.size_bytes}
                    for lease in sorted(self._leases.values(), key=lambda x: x.operation_id)
                    if lease.channel_id == channel_id
                ],
            }

    def close(self):
        """Idempotent carrier shutdown; one failure never skips the others.

        Empty local buffers do not prove downstream admission or body release.
        Outstanding leases remain until the original authenticated ACK. Failed
        carriers remain registered so a later close can retry them; successful
        carriers are retired exactly once. Recovery materials remain
        with their original artifact/capture owners; this credit ledger cannot
        reclaim them or manufacture a channel_id storage owner.
        """
        with self._lock:
            self._closed = True
            self._close_reason = self._close_reason or "closed"
            carriers = tuple(self._carriers)
        errors = []
        for carrier in carriers:
            try:
                carrier.close()
            except BaseException as exc:
                errors.append(exc)
            else:
                with self._lock:
                    self._carriers = [item for item in self._carriers if item is not carrier]
        if errors:
            raise errors[0]
