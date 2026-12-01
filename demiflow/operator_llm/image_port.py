"""The image domain's bound encoded-output capability."""
from abc import ABC, abstractmethod


class BoundImageWriter(ABC):
    """Write received image bytes and return the original ObjectRef dictionary.

    Implementations validate and stage through already-bound output authority;
    the image algorithm never receives a run, database, or publication owner.
    """
    @abstractmethod
    def store_image(self, raw, options):
        """Validate bounded encoded bytes under the sealed media options."""
        raise NotImplementedError
