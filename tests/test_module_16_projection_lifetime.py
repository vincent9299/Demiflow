"""Only an actual retired external snapshot extends its original owner."""
import gc
import weakref
from demiflow.execution.contracts.resident_projection import ResidentProjection
from test_runtime_v3_c import bounds


class Owner:
    def __init__(self):
        self.extra = 0
        self.projection = ResidentProjection(self,bounds(),self.values)
    def values(self):
        return (), 512 + self.extra


def test_projection_has_no_ordinary_backedge_but_external_old_snapshot_keeps_owner():
    previous = gc.isenabled()
    gc.disable()
    try:
        owner = Owner()
        ref = weakref.ref(owner)
        old = owner.projection.sample()
        owner.extra = 512
        owner.projection.changed()
        assert owner.projection.sample().revision > old.revision
        del owner
        assert ref() is not None  # Original external old query is still real.
        del old
        assert ref() is None
        owner = Owner()
        ref = weakref.ref(owner)
        owner.projection.sample()
        del owner
        assert ref() is None  # No external old pin: no cyclic-GC dependency.
    finally:
        if previous: gc.enable()
