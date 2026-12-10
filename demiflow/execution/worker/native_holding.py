"""Incremental native roots in the original physical FrameWorkspace.

Providers own lifecycle and pins. This index owns admission and the span/layout
union; it never releases another owner's body or grants IO.
"""
from demiflow.execution.contracts.dataflow_errors import DataflowError


class NativeHoldings:
    def __init__(self):
        self.owners = {}
        self.blocks = {}
        self.spans = []
        self.body_bytes = self.layout_bytes = self.opaque_bytes = 0
        self.hold_count = 0
        self.residual_bytes = 0

    @property
    def size(self):
        return (self.residual_bytes + self.body_bytes + self.layout_bytes + self.opaque_bytes
                + 512 * len(self.owners) + 512 * self.hold_count
                + 256 * len(self.spans) + 512 * len(self.blocks))

    def register(self, owner, bounds):
        if type(owner) is not str or not owner or len(owner) > 256 or owner in self.owners:
            raise DataflowError('FENCED', 'Native owner must have one original physical registration')
        if len(self.owners) >= bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Native owners exceed original structural bounds')
        self.owners[owner] = (-1, {}, bounds, 0)

    def prepare(self, owner, snapshot):
        from demiflow.execution.contracts.buffer_layout import NativeHoldingSnapshot
        from demiflow.execution.kernels.operator import _SpoolHolding
        if owner not in self.owners or type(snapshot) is not NativeHoldingSnapshot:
            raise DataflowError('FENCED', 'Native update requires its original owner and typed snapshot')
        revision, old, bounds, old_residual = self.owners[owner]
        residual = snapshot.non_native_retained_bytes
        if type(residual) is not int or not 0 <= residual < 2**63:
            raise DataflowError('INVALID_CONTRACT', 'Native snapshot needs its complete bounded residual')
        if snapshot.revision < revision:
            raise DataflowError('FENCED', 'Native owner revision moved backwards')
        # Query pins are short-lived. Keeping facts.block here would keep11's
        # snapshot pin alive, preventing its actual last release and thus the
        # next removal snapshot. Original providers retain the real bodies;
        # this physical index retains only the authenticated immutable facts.
        incoming = {key: (facts.identity, facts.parent_spans, facts.backing_bytes,
                          facts.layout_bytes, facts.body_charge)
                    for key, facts in snapshot.holdings}
        if len(incoming) > bounds.max_nodes or len(incoming) > bounds.max_pending_events:
            raise DataflowError('BUDGET_EXCEEDED', 'Native snapshot exceeds original hold bounds')
        if snapshot.revision == revision:
            if incoming != old or residual != old_residual:
                raise DataflowError('FENCED', 'Native snapshot changed at the original revision')
            return None
        # A new complete revision may replace the backing in an original
        # owner slot (e.g.11 publishes its real copied mmap). Treat this as
        # addition plus removal: admission includes BOTH roots before commit.
        # Same-revision mutation and a changed physical identity's immutable
        # facts remain fenced; hold_id is an owner-local slot, not a body ID.
        added = {key: facts for key, facts in incoming.items() if old.get(key) != facts}
        removed = {key: facts for key, facts in old.items() if incoming.get(key) != facts}
        # Copy only affected index entries; span updates preserve original
        # reference counts across owners and work epochs.
        blocks, spans = {}, self.spans
        body = layout = opaque = 0
        for change, changes in ((1, added), (-1, removed)):
            for facts in changes.values():
                key, parent_spans, backing_bytes, layout_bytes, body_charge = facts
                prior = blocks.get(key, self.blocks.get(key))
                if prior is not None and prior[0] != facts:
                    raise DataflowError('FENCED', 'Native identity changed its original layout or parent facts')
                count = (prior[1] if prior is not None else 0) + change
                if count < 0:
                    raise DataflowError('FENCED', 'Native release has no original physical hold')
                if prior is None or not count:
                    incoming_spans = parent_spans if body_charge else ()
                    parent = sum(high-low for low, high in incoming_spans)
                    if parent > body_charge:
                        raise DataflowError('INVALID_CONTRACT', 'Native parent proof exceeds original body charge')
                    layout += change * layout_bytes
                    opaque += change * (body_charge - parent)
                    for low, high in incoming_spans:
                        spans, delta = _SpoolHolding._change_span(spans, low, high, change)
                        body += delta
                blocks[key] = (facts, count)
        count = self.hold_count + len(added) - len(removed)
        block_count = len(self.blocks) + sum(key not in self.blocks and value[1] > 0 for key, value in blocks.items())
        block_count -= sum(key in self.blocks and value[1] == 0 for key, value in blocks.items())
        if max(count, block_count, len(spans)) > bounds.max_nodes:
            raise DataflowError('BUDGET_EXCEEDED', 'Native physical index exceeds original structural bounds')
        size = (self.residual_bytes + residual - old_residual + self.body_bytes + body + self.layout_bytes + layout + self.opaque_bytes + opaque
                + 512 * len(self.owners) + 512 * count + 256 * len(spans) + 512 * block_count)
        # Both snapshots pin old/new bodies while admission constructs its
        # bounded delta. Removing a body cannot fund a new body before exit.
        growth = max(0, size - self.size)
        transient = 256 + 128 * (len(incoming) + len(blocks) + len(spans))
        if not added:
            # A removal is reported after the original body has really exited.
            # Its freed body can fund the short snapshot, while old index
            # metadata remains charged until this update commits. Additions
            # never borrow this credit from a body still being replaced.
            growth -= max(0, -(body + layout + opaque))
        return (owner, snapshot.revision, incoming, blocks, spans, body, layout, opaque,
                count, size, residual, growth + transient)

    def commit(self, update):
        if update is None:
            return
        owner, revision, incoming, blocks, spans, body, layout, opaque, count, _, residual, _ = update
        self.residual_bytes += residual - self.owners[owner][3]
        self.owners[owner] = (revision, incoming, self.owners[owner][2], residual)
        for key, value in blocks.items():
            if value[1]:
                self.blocks[key] = value
            else:
                self.blocks.pop(key, None)
        self.spans = spans
        self.body_bytes += body
        self.layout_bytes += layout
        self.opaque_bytes += opaque
        self.hold_count = count

    def unregister(self, owner):
        if owner not in self.owners or self.owners[owner][1] or self.owners[owner][3]:
            raise DataflowError('FENCED', 'Native owner cannot retire before its last actual release')
        del self.owners[owner]

    def composed_size(self, basis):
        """Union codec-owned existing facts with actual providers; no alias guesses.

        Basis objects stay pinned by their real business/save scope. This
        temporary projection never changes provider revisions or ownership.
        """
        # Existing providers stay in their original index. Only new codec
        # identities need a temporary entry; empty/repeated bases must not
        # copy every registered block on each workspace check.
        seen = {}
        spans, extra = self.spans, 0
        for facts in basis:
            value = (facts.identity, facts.parent_spans, facts.backing_bytes,
                     facts.layout_bytes, facts.body_charge)
            registered = self.blocks.get(facts.identity)
            previous = registered[0] if registered is not None else seen.get(facts.identity)
            if previous is not None:
                if previous != value:
                    raise DataflowError('FENCED', 'Codec basis changed an original native identity')
                continue
            seen[facts.identity] = value
            parents = facts.parent_spans if facts.body_charge else ()
            parent = sum(high - low for low, high in parents)
            if parent > facts.body_charge:
                raise DataflowError('INVALID_CONTRACT', 'Codec parent exceeds its original body proof')
            extra += facts.layout_bytes + facts.body_charge - parent + 512
            if parents:
                from demiflow.execution.kernels.operator import _SpoolHolding
            for low, high in parents:
                spans, delta = _SpoolHolding._change_span(spans, low, high, 1)
                extra += delta
        return self.size + extra + 256 * (len(spans) - len(self.spans))

    def admission_size(self, update, basis):
        """Coexisting proposed roots, including basis already in the same union."""
        owner, _, incoming, blocks, spans, *rest = update
        _, old, _, old_residual = self.owners[owner]
        residual = update[-2]
        added = {key for key, value in incoming.items() if old.get(key) != value}
        transient = 256 + 128 * (len(incoming) + len(blocks) + len(spans))
        if added:
            from types import SimpleNamespace
            facts = tuple(SimpleNamespace(identity=value[0], parent_spans=value[1],
                backing_bytes=value[2], layout_bytes=value[3], body_charge=value[4])
                for key, value in incoming.items() if key in added)
            return (self.composed_size((*basis, *facts)) + 512 * len(added)
                    + max(0, residual - old_residual) + transient)
        if not blocks:
            # Only the ordinary metadata changed. The physical index and
            # codec union stay identical; keep the same transient allowance.
            return self.composed_size(basis) + residual - old_residual + transient
        from copy import copy
        final = copy(self)
        final.owners, final.blocks = dict(self.owners), dict(self.blocks)
        final.commit(update)
        # Removal facts are published after actual release. Only metadata is
        # still co-resident while this index commits its bounded delta.
        return final.composed_size(basis) + transient

    def owner_exited(self, owner):
        """Weak owner exit releases ordinary shells, never outstanding bodies.

        Query pins retain their provider's projection until their finalizer.
        A body-free owner that has actually disappeared cannot still own its
        ordinary objects. Native facts require their explicit last-release
        callback; another object's disappearance does not prove that exit.
        """
        if owner not in self.owners or self.owners[owner][1]:
            raise DataflowError('FENCED', 'Native owner exited with unconfirmed body release')
        self.residual_bytes -= self.owners[owner][3]
        del self.owners[owner]
