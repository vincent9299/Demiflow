"""Image content policy over a bound, finite temporary byte scope."""

from collections import OrderedDict
import hashlib
import threading

from demiflow.execution.contracts.recovery_contract import RecoveryContractError


class ImageValidator:
    """Validate encoded pixels and retain at most 256 content/policy proofs.

    The caller supplies only a bound scratch allocator and a policy factory.
    A proof skips decoding; it never authorizes publication or material reuse.
    """

    def __init__(self):
        self._proofs = OrderedDict()
        self._lock = threading.RLock()

    def validate(self, raw, *, limits, policy_factory, scratch):
        """Reject encoded and pixel limits before returning a content proof.

        Scratch owns finite file allocations and cleanup. This domain adapter
        chooses the decoder and preserves its original error classifications.
        """
        if len(raw) > limits['max_image_bytes']:
            raise ValueError('Image exceeds max_image_bytes')
        policy = policy_factory()
        key = (hashlib.sha256(raw).hexdigest(), tuple(sorted(limits.items())),
               tuple(sorted(policy.items())))
        with self._lock:
            if key in self._proofs:
                self._proofs.move_to_end(key)
                return
        from demiflow.collect.image_decode import decode_image
        with scratch(raw) as owned:
            try:
                decode_image(owned.uri, owned.sha256, policy,
                             temporary_directory=owned.directory,
                             allocate=owned.allocate_metadata)
            except OSError as exc:
                raise ValueError('Invalid image pixels: ' + str(exc)) from exc
            except (MemoryError, RuntimeError) as exc:
                raise RecoveryContractError('Image decoder resource failure: ' + str(exc)) from exc
        with self._lock:
            self._proofs[key] = True
            while len(self._proofs) > 256:
                self._proofs.popitem(last=False)
