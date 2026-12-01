"""Preserve declared local exception names in the original program payload.

Cloudpickle's dynamic class state omits the type's qualified name on Python
3.11. Catch policies use that full name, so flattening it breaks the worker's
whitelist. Only the already serialized exception class state is augmented;
failure messages remain data-only and never select an import or a constructor.
"""
from tempfile import TemporaryFile

import cloudpickle


class ProgramPickler(cloudpickle.CloudPickler):
    def reducer_override(self, value):
        reduced = super().reducer_override(value)
        if (isinstance(value, type) and issubclass(value, Exception)
                and '<locals>' in value.__qualname__
                and isinstance(reduced, tuple) and len(reduced) >= 3):
            state = reduced[2]
            if not (type(state) is tuple and len(state) == 2 and type(state[0]) is dict):
                raise TypeError('Unsupported dynamic exception program state')
            state = ({**state[0], '__qualname__': value.__qualname__}, state[1])
            reduced = (*reduced[:2], state, *reduced[3:])
        return reduced






def stage_payload(value, *, store, media_type, allow_live=False,
                  serialization_error="Program carries a live handle (connection/lock/FD); "
                                      "task/process scope requires a serializable declaration"):
    """Serialize once. Store limits apply to actual bytes written."""
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    with TemporaryFile() as stream:
        try:
            ProgramPickler(stream).dump(value)
        except (OSError, MemoryError, DataflowError):
            raise
        except Exception as exc:
            if allow_live:
                return None
            raise DataflowError("INVALID_CONTRACT", serialization_error + ": " + str(exc)) from exc
        size = stream.tell()
        stream.seek(0)
        return store.put(iter(lambda: stream.read(65536), b""), max_bytes=size, media_type=media_type)


def load_payload(chunks, *, store, payload_ref, bounds):
    """Verify the full sealed stream before unpickling within original scratch.

    Writable stores use their existing journal-owned KernelScratch. Historical
    read-only stores borrow only the current allocation's local scratch/FDs.
    """
    from contextlib import contextmanager
    import os
    import time
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.resources.contracts import ResourceError
    deadline = time.monotonic() + bounds.timeout_ms / 1000
    maximum = payload_ref.size_bytes
    if maximum <= 0:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program payload has no sealed bytes')
    window = min(bounds.max_resident_bytes, maximum)
    @contextmanager
    def material():
        if store._readonly:
            from demiflow.resources.capacity import allocation_temporary_file
            with allocation_temporary_file(max_bytes=maximum, max_io_bytes=window, store=store,
                                           deadline_ms=bounds.timeout_ms) as stream:
                stream.writelines(chunks)
                if stream.tell() != maximum:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Program payload extent differs from its sealed reference')
                stream.seek(0)
                yield stream
        else:
            store.require_file_slots(store.SCRATCH_FILES + store.READ_FILES)
            with store.scratch(max_bytes=maximum, max_io_bytes=window) as scratch:
                position = 0
                for raw in chunks:
                    view = memoryview(raw)
                    for start in range(0, len(view), window):
                        if time.monotonic() >= deadline:
                            raise DataflowError('DEADLINE_EXCEEDED', 'Program loading exceeded its original deadline')
                        part = raw if start == 0 and len(raw) <= window else bytes(view[start:start + window])
                        scratch.write_at(position, part)
                        position += len(part)
                if position != maximum:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Program payload extent differs from its sealed reference')
                # Borrow the original FD, then close this wrapper before the
                # original KernelScratch can settle and refund its bytes.
                with os.fdopen(scratch.fd, 'rb', closefd=False) as stream:
                    stream.seek(0)
                    yield stream
    try:
        with material() as stream:
            try:
                return cloudpickle.load(stream)
            except DataflowError:
                raise
            except ResourceError:
                raise
            except Exception as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Program payload failed to load: ' + str(exc)) from exc
    except ResourceError as exc:
        raise DataflowError('RESOURCE_INFEASIBLE', str(exc)) from exc


def load_private_payload(store, ref):
    """Verify the complete sealed input before running its first pickle opcode.

    Reads into the same buffer for every storage window, including tighter
    live windows when resuming a previously admitted stage.
    """
    import hashlib
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    buffer = bytearray(ref.size_bytes)
    store.read_into(ref, buffer)
    if hashlib.sha256(buffer).hexdigest() != ref.digest:
        raise DataflowError('CORRUPT_ARTIFACT', 'Private task program digest differs')
    try:
        return cloudpickle.loads(buffer)
    except Exception as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program payload failed to load: ' + str(exc)) from exc
