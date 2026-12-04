"""Passive program loading facts; analysis and actual decoding belong to seal."""
from types import MappingProxyType

from demiflow.resources.contracts import _plain_mapping
from .dataflow_errors import DataflowError

SCHEMA = 'demiflow.program_load_facts.v1'
PROGRAM_SCHEMA = 'demiflow.dataflow_program.v4'
PROGRAM_MEDIA = 'application/x-demiflow-program-v4'


def validate_program_load_facts(value):
    """Check closed material/proof relationships without running an analyzer."""
    from .dataflow import ArtifactRef, ProgramLoadFacts, _ident, _int, _sha256
    if type(value) is not ProgramLoadFacts or value.schema != SCHEMA:
        raise DataflowError('INVALID_CONTRACT', 'Unknown program loading facts')
    if type(value.manifest_ref) is not ArtifactRef or value.manifest_ref.media_type != PROGRAM_MEDIA:
        raise DataflowError('INVALID_CONTRACT', 'Loading facts require the original v4 manifest')
    if (value.mode not in ('pickle', 'thread_live')
            or value.mode == 'pickle' and type(value.payload_ref) is not ArtifactRef
            or value.mode == 'thread_live' and value.payload_ref is not None):
        raise DataflowError('INVALID_CONTRACT', 'Program mode and original payload are inconsistent')
    sources = _plain_mapping(value.source_refs)
    if sources is None:
        raise DataflowError('INVALID_CONTRACT', 'Program sources require a passive mapping')
    for name, ref in sources.items():
        if type(name) is not str or not name or len(name) > 4096 or type(ref) is not ArtifactRef:
            raise DataflowError('INVALID_CONTRACT', 'Program source names require original bounded refs')
    if value.shared_owner is not None:
        _sha256(value.shared_owner, 'Original shared program owner')
    if value.decoder_profile is None:
        if value.retained_bytes is not None or value.decode_peak_bytes is not None:
            raise DataflowError('INVALID_CONTRACT', 'Unknown decoder cannot claim a memory proof')
    else:
        _ident(value.decoder_profile, 'Decoder algorithm/ABI/helper profile')
        for name in ('retained_bytes', 'decode_peak_bytes'):
            _int(getattr(value, name), name, minimum=0, maximum=2**63-1)
        if value.decode_peak_bytes < value.retained_bytes:
            raise DataflowError('INVALID_CONTRACT', 'Decoder peak omits its returned program')


def freeze_graph_program_loads(graph):
    """Require exact coverage of all original program occurrences in graph v5."""
    from .dataflow import ProgramLoadFacts, GraphNode, FitJobNode, shared_binding
    if graph.schema != 'demiflow.dataflow_graph.v5':
        if graph.program_loads is not None:
            raise DataflowError('INVALID_CONTRACT', 'Historical graph cannot acquire loading facts')
        return None
    facts = _plain_mapping(graph.program_loads)
    if facts is None:
        raise DataflowError('INVALID_CONTRACT', 'Graph v5 requires explicit original loading facts')
    occurrences = (*graph.nodes, *graph.jobs)
    if any(type(node) not in (GraphNode, FitJobNode) for node in occurrences):
        raise DataflowError('INVALID_CONTRACT', 'Loading facts require exact passive original graph members')
    if len({n.occurrence_id for n in occurrences}) != len(occurrences):
        raise DataflowError('INVALID_CONTRACT', 'Program occurrences must be unique across nodes and jobs')
    programs = {n.occurrence_id: n.program_ref for n in occurrences if n.program_ref is not None}
    if set(facts) != set(programs):
        raise DataflowError('INVALID_CONTRACT', 'Loading facts must cover exactly all original programs')
    for occurrence, fact in facts.items():
        if type(fact) is not ProgramLoadFacts or fact.manifest_ref != programs[occurrence]:
            raise DataflowError('INVALID_CONTRACT', 'Loading fact changed its original manifest binding')
        validate_program_load_facts(fact)
    shared_groups = {}
    for node in occurrences:
        if node.program_ref is None:
            continue
        configuration = node.configuration if type(node) is FitJobNode else node.kernel.configuration
        shared = shared_binding(configuration, node.occurrence_id)
        fact = facts[node.occurrence_id]
        if fact.shared_owner != (None if shared is None else shared['owner']):
            raise DataflowError('INVALID_CONTRACT', 'Loading facts changed the original shared owner')
        if shared is not None:
            original_group = (tuple(shared['members']), shared['state_owner'])
            if shared_groups.setdefault(shared['owner'], original_group) != original_group:
                raise DataflowError('INVALID_CONTRACT', 'Shared loading declarations disagree on original membership')
            for member in shared['members']:
                other = facts.get(member)
                if other is None or (other.shared_owner, other.mode, other.payload_ref) != (
                        fact.shared_owner, fact.mode, fact.payload_ref):
                    raise DataflowError('INVALID_CONTRACT', 'Shared program loading membership or payload differs')
    return MappingProxyType(dict(facts))


def program_load_manifest_projection(value, *, bounds):
    """Project the same closed facts without the self-referencing manifest ref."""
    from .dataflow_codec import _project_payload
    from .local_boundary import _freeze
    validate_program_load_facts(value)
    payload = _project_payload(value, 'ProgramLoadFacts', bounds=bounds)
    payload.pop('manifest_ref')
    return _freeze(payload)


def validate_program_load_manifest(value, *, manifest_ref, loading, bounds):
    """Compare an authenticated manifest's projection to its original graph facts.

    The caller verifies actual manifest/material bytes and profile compatibility;
    equality here never authenticates a supplied digest or authorizes decoding.
    """
    from .bounded_values import copied_metadata
    from .dataflow import thaw_json
    expected = program_load_manifest_projection(value, bounds=bounds)
    if manifest_ref != value.manifest_ref or copied_metadata(loading, bounds=bounds) != thaw_json(expected):
        raise DataflowError('INVALID_CONTRACT', 'Manifest loading projection differs from its original graph')
    return value
