"""Local lifetime bookkeeping for14's original resident projection.

The original account remains the only admission authority. Cached projections
are immutable, and an externally retained old projection remains a real pin.
No durable ownership, resource grant or second physical memory account is made.
"""
from functools import wraps
import weakref
import threading

from ..contracts.dataflow_errors import DataflowError
from ..contracts.record_codec import admit_workspace


def _resident_mutation(method):
    """Publish one complete revision after a possibly nested storage mutation."""
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        projection = self._resident_projection
        if projection is None:  # A not-yet-exposed frozen value has no bound projection.
            return method(self, *args, **kwargs)
        with projection.lock:
            projection.depth += 1
            failure = None
            try:
                return method(self, *args, **kwargs)
            except BaseException as exc:
                failure = exc
                raise
            finally:
                projection.depth -= 1
                if not projection.depth:
                    try:
                        projection.changed()
                    except BaseException as cleanup:
                        if failure is None:
                            raise
                        failure.add_note('Resident projection also failed: ' + str(cleanup))
    return wrapped


from ..contracts.resident_projection import ResidentProjection as _ResidentProjection
