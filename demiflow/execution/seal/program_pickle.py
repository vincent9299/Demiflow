"""Preserve declared local exception names in the original program payload.

Cloudpickle's dynamic class state omits the type's qualified name on Python
3.11. Catch policies use that full name, so flattening it breaks the worker's
whitelist. Only the already serialized exception class state is augmented;
failure messages remain data-only and never select an import or a constructor.
"""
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






def stage_payload(value, *, store, media_type, bounds, allow_live=False,
                  serialization_error="Program carries a live handle (connection/lock/FD); "
                                      "task/process scope requires a serializable declaration"):
    """Serialize once into original charged scratch, then publish its stream."""
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.resources.contracts import ResourceError
    window = min(65536, bounds.max_resident_bytes)
    with store.scratch(max_bytes=bounds.max_spill_bytes, max_io_bytes=window) as scratch:
        class Writer:
            def write(self, raw):
                # Pickler owns raw already. Bound each extra I/O copy without
                # retaining another complete serialized program in memory.
                view = memoryview(raw)
                for start in range(0, len(view), window):
                    part = raw if type(raw) is bytes and len(raw) <= window else bytes(view[start:start + window])
                    scratch.append(part)
                return len(view)
        try:
            ProgramPickler(Writer()).dump(value)
        except (OSError, MemoryError, DataflowError, ResourceError, RecoveryContractError):
            raise
        except Exception as exc:
            if allow_live:
                return None
            raise DataflowError("INVALID_CONTRACT", serialization_error + ": " + str(exc)) from exc
        chunks = (scratch.read_at(offset, min(window, scratch.size - offset))
                  for offset in range(0, scratch.size, window))
        # Both physical copies remain charged until the original scratch
        # context has actually closed and settled its inode.
        return store.put(chunks, max_bytes=scratch.size, media_type=media_type)


def load_payload(chunks, *, store, payload_ref, bounds):
    """Verify the full sealed stream before unpickling within original scratch.

    Writable stores use their existing journal-owned KernelScratch. Historical
    read-only stores borrow only the current allocation's local scratch/FDs.
    The admitted input iterator is closed before its scratch is released,
    including failed admission or copying. A cleanup failure never replaces
    the original load failure; successful decoding returns the sealed object.
    """
    from contextlib import contextmanager
    import os
    import time
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.resources.contracts import ResourceError
    deadline = time.monotonic() + bounds.timeout_ms / 1000
    def check_deadline():
        if time.monotonic() >= deadline:
            raise DataflowError('DEADLINE_EXCEEDED', 'Program loading exceeded its original deadline')

    maximum = payload_ref.size_bytes
    if maximum <= 0:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program payload has no sealed bytes')
    window = min(bounds.max_resident_bytes, maximum)
    chunks = iter(chunks)
    reader_closed = False

    @contextmanager
    def reader_scope():
        # Inner scopes close before the scratch owner can settle. The outer
        # scope also handles admission failures before a scratch exists.
        nonlocal reader_closed
        failure = None
        try:
            yield
        except BaseException as exc:
            failure = exc
            raise
        finally:
            if not reader_closed:
                reader_closed = True
                close = getattr(chunks, 'close', None)
                if close is not None:
                    try:
                        close()
                    except BaseException as cleanup:
                        if failure is None:
                            raise
                        failure.add_note('Program reader cleanup also failed: ' + str(cleanup))

    @contextmanager
    def material():
        check_deadline()
        if store.readonly:
            from demiflow.resources.capacity import allocation_temporary_file
            with allocation_temporary_file(max_bytes=maximum, max_io_bytes=window, store=store,
                                           deadline_ms=bounds.timeout_ms) as stream, reader_scope():
                stream.writelines(chunks)
                if stream.tell() != maximum:
                    raise DataflowError('CORRUPT_ARTIFACT', 'Program payload extent differs from its sealed reference')
                stream.seek(0)
                yield stream
        else:
            files = store.file_window(maximum=bounds.max_open_files)
            store.require_file_slots(files.scratch_files + files.read_files,
                                     maximum=bounds.max_open_files)
            with store.scratch(max_bytes=maximum, max_io_bytes=window) as scratch, reader_scope():
                position = 0
                for raw in chunks:
                    view = memoryview(raw)
                    for start in range(0, len(view), window):
                        check_deadline()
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
        with reader_scope(), material() as stream:
            # The iterator may spend the last of its deadline authenticating
            # its final chunk. Never execute pickle code after that cutoff.
            check_deadline()
            try:
                value = cloudpickle.load(stream)
                check_deadline()
                return value
            except DataflowError:
                raise
            except (ResourceError, RecoveryContractError, OSError, MemoryError):
                raise
            except Exception as exc:
                raise DataflowError('CORRUPT_ARTIFACT', 'Program payload failed to load: ' + str(exc)) from exc
    except ResourceError as exc:
        # Capacity failure is not evidence that an authority/fence failure can
        # be retried with more scratch. Keep those original control facts.
        if exc.code not in {'QUOTA_EXCEEDED', 'CAPACITY_PENDING',
                            'UNSATISFIABLE_CONSTRAINT', 'RESOURCE_QUANTIZATION_EXCEEDS_BUDGET'}:
            raise
        raise DataflowError('RESOURCE_INFEASIBLE', str(exc)) from exc


def load_private_payload(store, ref):
    """Verify the complete sealed input before running its first pickle opcode.

    Reads into the same buffer for every storage window, including tighter
    live windows when resuming a previously admitted stage.
    """
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    from demiflow.execution.contracts.recovery_contract import RecoveryContractError
    from demiflow.resources.contracts import ResourceError
    buffer = bytearray(ref.size_bytes)
    store.read_into(ref, buffer)
    # The original read_into contract returns only after extent and digest
    # verification. Do not scan this full admitted buffer a second time.
    try:
        return cloudpickle.loads(buffer)
    except (DataflowError, ResourceError, RecoveryContractError, OSError, MemoryError):
        raise
    except Exception as exc:
        raise DataflowError('CORRUPT_ARTIFACT', 'Program payload failed to load: ' + str(exc)) from exc
