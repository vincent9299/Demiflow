"""Pure fixed-reference authority checks for whole finite inputs.

03 freezes these original seal refs before dispatch, after 11 proves complete
material and 13 authenticates any restored mapping. Streaming inputs do not
wait. Content validity alone never authorizes an arbitrary ref for a work.
"""
from dataclasses import dataclass

from .dataflow_errors import DataflowError


@dataclass(frozen=True)
class WholeFiniteSeal:
    """11's already-verified seal projection, not a new persisted authority."""
    seal_ref: object
    scope_id: str
    members: tuple

    def __post_init__(self):
        from .dataflow import ArtifactRef, ProducerCompletion, _text
        from .record_codec import SEAL_MEDIA_TYPE
        _text(self.scope_id, 'WholeFiniteSeal.scope_id')
        if (type(self.seal_ref) is not ArtifactRef or self.seal_ref.media_type != SEAL_MEDIA_TYPE
                or type(self.members) is not tuple or len(self.members) > 16384
                or any(type(value) is not ProducerCompletion for value in self.members)):
            raise DataflowError('INVALID_CONTRACT', 'Whole finite input requires original typed seal and producer facts')


def validate_whole_finite_input(work, *, spec, seal, bounds):
    """Check a borrowed/adopted/restored seal against this already-bound work."""
    from .dataflow import PartitionWork, ExchangeSpec
    if (type(work) is not PartitionWork or work.chunk is not None or type(spec) is not ExchangeSpec
            or spec.mode != 'finite_sealed' or work.partition_id not in spec.consumer_partitions
            or type(seal) is not WholeFiniteSeal or seal.scope_id != spec.scope_id
            or seal.seal_ref not in work.input_refs):
        raise DataflowError('FENCED', 'Whole finite input is not an original fixed reference of this work')
    if len(seal.members) > bounds.max_partitions or seal.seal_ref.size_bytes > bounds.max_control_bytes:
        raise DataflowError('BUDGET_EXCEEDED', 'Finite seal exceeds its original control or producer window')
    producers = tuple(member.partition_id for member in seal.members)
    if (len(producers) != len(set(producers)) or set(producers) != set(spec.producer_partitions)
            or any(member.generation != spec.route_epoch or member.status != 'succeeded' for member in seal.members)):
        raise DataflowError('FENCED', 'Whole finite input lacks its complete original successful producer scope')
    return seal


def validate_whole_finite_inputs(work, *, inputs, seals, bounds):
    """Require every finite edge's fixed ref; legacy empty refs grant no access.

    ``seals`` maps original edge_id to WholeFiniteSeal, in any mapping order.
    The finite subsequence of work.input_refs follows the original sealed
    input order. Other entries remain 11/13's authenticated parked/durable
    carriers; this finite-only check never grants access to those entries.
    One original carrier cannot identify two different input edges.
    """
    from .dataflow import PartitionWork, ExchangeSpec, ArtifactRef
    from .record_codec import SEAL_MEDIA_TYPE
    from demiflow.resources.contracts import _plain_mapping
    if (type(work) is not PartitionWork or work.chunk is not None or type(inputs) is not tuple
            or len(inputs) > bounds.max_edges or any(type(spec) is not ExchangeSpec for spec in inputs)
            or _plain_mapping(seals) is None or len(seals) > bounds.max_edges):
        raise DataflowError('INVALID_CONTRACT', 'Whole finite authority requires original bounded sealed inputs')
    specs = {spec.edge_id: spec for spec in inputs if spec.mode == 'finite_sealed'
             and work.partition_id in spec.consumer_partitions}
    if len(specs) != sum(spec.mode == 'finite_sealed' and work.partition_id in spec.consumer_partitions for spec in inputs):
        raise DataflowError('FENCED', 'Whole input repeats an original finite edge')
    if set(seals) != set(specs) or any(type(seal) is not WholeFiniteSeal for seal in seals.values()):
        raise DataflowError('FENCED', 'Whole work must bind all and only its original finite inputs')
    if (len(work.input_refs) > bounds.max_pending_events
            or any(type(ref) is not ArtifactRef for ref in work.input_refs)):
        raise DataflowError('INVALID_CONTRACT', 'Whole input refs require bounded original reliable carriers')
    if len(set(work.input_refs)) != len(work.input_refs):
        raise DataflowError('FENCED', 'Whole input repeats an original carrier')
    finite_refs = tuple(ref for ref in work.input_refs if ref.media_type == SEAL_MEDIA_TYPE)
    expected = tuple(seals[key].seal_ref for key in specs)
    if len(set(expected)) != len(expected) or expected != finite_refs:
        raise DataflowError('FENCED', 'Whole work fixed refs differ from the original ordered finite seals')
    for key in specs:
        validate_whole_finite_input(work, spec=specs[key], seal=seals[key], bounds=bounds)
    return work.input_refs
