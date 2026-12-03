"""Terminal blocks implementation."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict
import json
import sys
from demiflow.execution.contracts.dataflow import BlockPartition, stage_resident_bytes
from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.storage.segments import RecordBlocks, block_chunks
from demiflow.execution.contracts.recovery_contract import identity


def declared_blocks(graph, terminal, bounds):
    """Infer only an explicitly declared layout through preserving unary nodes."""
    nodes = {node.occurrence_id: node for node in graph.nodes}
    incoming = {}
    for edge in graph.edges:
        incoming.setdefault(edge.consumer, []).append(edge.producer)
    from demiflow.execution.contracts.dataflow_kinds import kinds_with
    preserving = kinds_with('keeps_layout')
    current = terminal
    reorder = None
    seen = set()
    while len(incoming.get(current, ())) == 1:
        current = incoming[current][0]
        if current in seen or len(seen) > bounds.max_depth:
            raise DataflowError('INVALID_CONTRACT', 'cyclic terminal block declaration')
        seen.add(current)
        node = nodes[current]
        if node.kernel.kind not in preserving:
            return None
        if node.kernel.kind == 'RandomizeBlockOrderOp' and reorder is None:
            reorder = current
        if node.kernel.kind in ('RepartitionOp', 'RandomShuffleOp'):
            count = node.kernel.configuration.get('num_blocks')
            if count is not None:
                if type(count) is not int or not 1 <= count <= bounds.max_partitions:
                    raise DataflowError('BUDGET_EXCEEDED', 'declared logical block count exceeds bound')
                return reorder or current, count
            return None
    return None


def _manifest_stack_bytes(stack):
    return (sys.getsizeof(stack) + 32 * (len(stack) // 3)
        + sum(sys.getsizeof(stack[i]) for i in range(1, len(stack), 3)
              if stack[i] is not None))


def _manifest_atom(value):
    # Closed JSON leaves: no encoder instance, recursive generator or copied
    # subtree survives between tokens. Finite floats were validated above.
    if type(value) is str:
        return json.encoder.encode_basestring(value).encode('utf-8')
    if value is None:
        return b'null'
    if type(value) is bool:
        return b'true' if value else b'false'
    return str(value).encode('ascii')

class TerminalBlocks(RecordBlocks):
    """Final-result block layout and receipt descriptors over one physical store."""
    def __init__(self, services, partition_id, *, declaration=None, partitioned=True, budget=None,
                 frame_call=None, coalesce_allowed=None, reconcile_tail=False):
        work = getattr(services, 'work', None)
        if work is not None and partition_id != work.partition_id:
            raise DataflowError('FENCED', 'Terminal blocks differ from their original work partition')
        super().__init__(getattr(services, 'store', None), services.bounds, partition_id,
            assignment=getattr(services, 'assignment', None), check_stop=getattr(services, 'check_stop', None),
            partitioned=partitioned, budget=budget, frame_call=frame_call,
            coalesce_allowed=coalesce_allowed, reconcile_tail=reconcile_tail, metadata_accounted=False)
        if declaration is not None and partitioned:
            self._layouts.add(declaration)
            occurrence, count = declaration
            for index in range(count):
                self._block(BlockPartition(occurrence, index, count))


    def manifest_partitions(self):
        keys = self.prepare_blocks()
        out = []
        with self.hold_metadata(keys), self.hold_metadata(out):
            for key in keys:
                tag, ref, rows, size = self.seal_block(key)
                partition = {'partition_id': identity(['terminal-block-v1', self.partition_id, asdict(tag)]) if tag else self.partition_id,
                             'rows': rows, 'bytes': size, 'data_ref': asdict(ref)}
                if tag is not None:
                    partition['block_partition'] = asdict(tag)
                out.append(partition)
        return out

    def scalar_workspace(self, *, resident_bytes, retained):
        # The sealed index reservation and any previous worker-side Arrow
        # parent are still live beside this scalar's input and result.
        from demiflow.execution.contracts.record_codec import resident_limit
        memory = resident_limit(self.bounds, resident_bytes) - self._metadata_limit - retained
        cached = getattr(self.store, '_arrow_payload_cache', None)
        if cached is not None and cached.ref is not None:
            from demiflow.execution.contracts.record_codec import metadata_bytes
            memory -= cached.ref.size_bytes + cached.batch.get_total_buffer_size() + metadata_bytes(cached.header)
        return memory

    def stream(self):
        from demiflow.execution.storage.streams import frame_stream
        from demiflow.execution.contracts.record_codec import read_chunk_bytes
        owner = self
        class View:
            def __init__(self):
                self.seek(0)
            def flush(self):
                owner.flush()
            def seek(self, offset, whence=0):
                if hasattr(self, '_stream'):
                    self._stream.close()
                if offset != 0 or whence not in (0, 2):
                    raise ValueError('terminal segment view supports rewind/end only')
                def chunks():
                    for part in owner.manifest_partitions():
                        from demiflow.execution.contracts.dataflow import ArtifactRef
                        yield from block_chunks(owner.store, ArtifactRef(**part['data_ref']), owner.bounds,
                            chunk_bytes=read_chunk_bytes(owner.bounds, stage_resident_bytes(owner.assignment)))
                self._stream = frame_stream(chunks() if whence == 0 else iter(()), owner.bounds, resident_bytes=stage_resident_bytes(owner.assignment))
            def readline(self, size=-1):
                return self._stream.readline(size)
            @property
            def buffered_bytes(self):
                return self._stream.buffered_bytes
        return View()

    def manifest_chunks(self, manifest):
        from demiflow.execution.contracts.recovery_contract import document
        if self._workspace_limit is None:
            raw = document(manifest, self.bounds.max_control_bytes)
            return len(raw), iter((raw,))
        from demiflow.execution.contracts.record_codec import _json_shape, _string_size
        size, _ = _json_shape(manifest, self.bounds.max_control_bytes)
        def token_size(value):
            if isinstance(value, Mapping):
                return max((max(_string_size(k), token_size(v)) for k, v in value.items()), default=2)
            if type(value) in (list, tuple):
                return max((token_size(v) for v in value), default=2)
            if type(value) is float:
                import math
                if not math.isfinite(value):
                    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
                    raise RecoveryContractError('Nonfinite execution metadata')
            return _json_shape(value, self.bounds.max_control_bytes)[0]
        # One iterative encoder holds only the open path and its sorted key
        # lists. A recursive JSONEncoder retains a generator at every level;
        # charging every manifest node also outlives already encoded siblings.
        # Unicode token (at most four bytes/code point), encoded token and
        # the writer's previous bytes coexist; three object shells fit128.
        token_workspace = 6 * token_size(manifest) + 128
        token_size = None  # Drop the recursive measuring closure before encoding.
        encoder_bytes = 0
        def chunks():
            stack, pending, ready, total = [], manifest, True, 0
            try:
                while ready or stack:
                    self._check_workspace(encoder_bytes + token_workspace + _manifest_stack_bytes(stack))
                    if ready:
                        value, pending, ready = pending, None, False
                        if isinstance(value, Mapping):
                            # Bound sorting plus the expanded flat stack before
                            # constructing either, using only closed key count.
                            self._check_workspace(encoder_bytes + token_workspace
                                + _manifest_stack_bytes(stack) + 192 + 16 * len(value))
                            keys = sorted(value)
                            stack.extend((value, keys, 0))
                            raw = b'{'
                            value = keys = None
                        elif type(value) in (list, tuple):
                            self._check_workspace(encoder_bytes + token_workspace
                                + _manifest_stack_bytes(stack) + 192)
                            stack.extend((value, None, 0))
                            raw = b'['
                            value = None
                        else:
                            raw = _manifest_atom(value)
                            value = None
                    else:
                        value, keys, index = stack[-3:]
                        if index == len(value):
                            raw = b'}' if keys is not None else b']'
                            del stack[-3:]
                            value = keys = None
                        else:
                            stack[-1] = index + 1
                            if index:
                                total += 1
                                yield b','
                            if keys is not None:
                                key = keys[index]
                                raw = _manifest_atom(key)
                                total += len(raw)
                                yield raw
                                del raw
                                total += 1
                                yield b':'
                                pending = value[key]
                                key = None
                            else:
                                pending = value[index]
                            ready = True
                            value = keys = None
                            continue
                    total += len(raw)
                    if total > size:
                        raise DataflowError('INVALID_CONTRACT', 'terminal manifest changed while encoding')
                    yield raw
                    del raw
                if total != size:
                    raise DataflowError('INVALID_CONTRACT', 'terminal manifest differs from measured size')
            finally:
                stack.clear()
        iterator = chunks()
        encoder_bytes = (sys.getsizeof(iterator) + sys.getsizeof(chunks.__closure__)
            + sum(sys.getsizeof(cell) for cell in chunks.__closure__))
        self._check_workspace(encoder_bytes + token_workspace + 64)
        return size, iterator
