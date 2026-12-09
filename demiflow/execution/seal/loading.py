"""Program-owned loading facts and the pure physical-instance projection."""
from collections.abc import Mapping
from types import MappingProxyType
from contextlib import contextmanager
from contextvars import ContextVar

from demiflow.execution.contracts.dataflow_errors import DataflowError
from demiflow.execution.contracts.dataflow_codec import artifact_reference_fields, artifact_reference_from_fields
from demiflow.execution.contracts.record_codec import json_metadata_memory_bound
from demiflow.execution.contracts.recovery_contract import document
from .program_codec import PROFILE, LIVE_PROFILE


_compilation_sizes = ContextVar('demiflow_compilation_loading_sizes', default=None)


@contextmanager
def compilation_loading_proofs():
    """Reuse immutable loading-format sizes only inside one pure compilation.

    At most one entry per declared node retains existing facts and a scalar
    size. The scope releases every reference on exit; runtime loaders and
    unrelated compilations never share this temporary table.
    """
    sizes = {}
    token = _compilation_sizes.set(sizes)
    try:
        yield
    finally:
        sizes.clear()
        _compilation_sizes.reset(token)


def _loading_pin_bytes(fact, bounds):
    from demiflow.execution.contracts.dataflow import thaw_json
    from demiflow.execution.contracts.program_loading import program_load_manifest_projection
    sizes = _compilation_sizes.get()
    previous = None if sizes is None else sizes.get(id(fact))
    if previous is not None and previous[0] is fact and previous[1] == bounds:
        return previous[2]
    value = (fact.manifest_ref.size_bytes - len(document(
        thaw_json(program_load_manifest_projection(fact, bounds=bounds))))
        - (0 if fact.payload_ref is None else len(document(artifact_reference_fields(fact.payload_ref))))
        - len(document({name: artifact_reference_fields(ref) for name, ref in fact.source_refs.items()})))
    if sizes is not None:
        if len(sizes) >= bounds.max_nodes:
            sizes.clear()
        sizes[id(fact)] = (fact, bounds, value)
    return value


def identity_workspace(code_identity, sources):
    """Bound closed identity copies and source authentication before validation."""
    from demiflow.execution.contracts.control_memory import json_memory
    encoded = len(document(code_identity))
    # Compare the original manifest pin to the pin in the authenticated passive
    # payload. Reuse that sealed dependency closure; do not rediscover imports
    # or invoke source/sink identity callbacks while loading. Source validation
    # streams bytes; its last input chunk and one 64KiB file chunk may coexist.
    return 3 * json_memory(code_identity, maximum=2**63-1) + 4 * encoded + 4096 + max(
        (max(2 * ref.size_bytes + 131072, 1024**2) for ref in sources.values()), default=0)


def manifest_workspace(ref, manifest):
    """Bound the actual authenticated JSON shape, retaining all identity roots."""
    from demiflow.execution.contracts.control_memory import json_memory
    return 4096 + 4 * ref.size_bytes + 3 * json_memory(manifest, maximum=2**63-1)


def source_refs(manifest):
    result = {}
    for values in (manifest.get('business_sources', {}), manifest.get('shared_sources', {}).get('refs', {})):
        for name, raw in values.items():
            ref = artifact_reference_from_fields(raw)
            if name in result and result[name] != ref:
                raise DataflowError('CODE_MISMATCH', 'Loading source identities conflict')
            result[name] = ref
    return result


def program_retained_bound(fact):
    """Include the original private-loader closure and its frozen proof roots."""
    return fact.retained_bytes + json_metadata_memory_bound(fact.manifest_ref.size_bytes) + 4096


def manifest_loading(manifest, proof):
    """Produce the frozen contract's projection before the manifest has a ref."""
    sources = source_refs(manifest)
    peak = proof.get('decode_peak_bytes')
    if peak is not None:
        peak += identity_workspace(manifest['code_identity'], sources)
    return dict(schema='demiflow.program_load_facts.v1',
        mode='thread_live' if 'thread_attempt' in manifest else 'pickle',
        payload_ref=manifest.get('payload_ref'),
        source_refs={name: artifact_reference_fields(ref) for name, ref in sources.items()},
        shared_owner=manifest.get('shared_actor', {}).get('owner'),
        decoder_profile=proof.get('decoder_profile'), retained_bytes=proof.get('retained_bytes'),
        decode_peak_bytes=peak)


def facts_from_manifest(ref, manifest, *, bounds):
    """Validate material relationships and construct the codec owner's DTO."""
    from demiflow.execution.contracts.dataflow import ProgramLoadFacts
    from demiflow.execution.contracts.program_loading import validate_program_load_manifest
    raw = manifest.get('loading')
    if type(raw) is not dict:
        raise DataflowError('INVALID_CONTRACT', 'Program has no authenticated loading facts')
    expected_keys = {'schema', 'mode', 'payload_ref', 'source_refs', 'shared_owner',
                     'decoder_profile', 'retained_bytes', 'decode_peak_bytes'}
    if set(raw) != expected_keys or type(raw['source_refs']) is not dict:
        raise DataflowError('INVALID_CONTRACT', 'Program loading facts have unknown fields')
    payload = None if raw['payload_ref'] is None else artifact_reference_from_fields(raw['payload_ref'])
    sources = {name: artifact_reference_from_fields(value) for name, value in raw['source_refs'].items()}
    fact = ProgramLoadFacts(**{**raw, 'manifest_ref': ref, 'payload_ref': payload, 'source_refs': sources})
    expected_payload = manifest.get('payload_ref')
    if (raw['mode'] != ('thread_live' if 'thread_attempt' in manifest else 'pickle')
            or raw['payload_ref'] != expected_payload or sources != source_refs(manifest)
            or raw['shared_owner'] != manifest.get('shared_actor', {}).get('owner')):
        raise DataflowError('CORRUPT_ARTIFACT', 'Program loading facts changed original materials')
    validate_program_load_manifest(fact, manifest_ref=ref, loading=raw, bounds=bounds)
    return fact


def program_loading_bound(graph, stages, *, constants_ref, bounds):
    """Return the full loading peak without IO, live lookup or business calls.

    Stages select payloads, while original seal authentication still visits
    every graph program. None means the supplied original graph cannot prove
    loading, never a free load or a substitute physical grant.
    """
    from demiflow.execution.contracts.dataflow import ArtifactRef, Bounds, DataflowGraph, StageSpec
    from demiflow.execution.contracts.program_loading import validate_program_load_facts
    if type(graph) is not DataflowGraph or type(bounds) is not Bounds or type(constants_ref) is not ArtifactRef:
        raise DataflowError('INVALID_CONTRACT', 'Loading query requires original typed inputs')
    if type(stages) not in (tuple, list):
        raise DataflowError('INVALID_CONTRACT', 'Loading stages must be an original passive sequence')
    if constants_ref.media_type != 'application/x-demiflow-constants-v3':
        raise DataflowError('INVALID_CONTRACT', 'Loading query needs the original constants format')
    stages = tuple(stages)
    if any(type(stage) is not StageSpec for stage in stages):
        raise DataflowError('INVALID_CONTRACT', 'Loading query requires original StageSpec values')
    occurrences = tuple(occ for stage in stages for occ in stage.occurrences)
    nodes = {n.occurrence_id: n for n in (*graph.nodes, *graph.jobs)}
    if (not stages or len(stages) > bounds.max_nodes or len(nodes) > bounds.max_nodes
            or len({s.stage_id for s in stages}) != len(stages)
            or len(set(occurrences)) != len(occurrences) or not set(occurrences) <= nodes.keys()):
        raise DataflowError('INVALID_CONTRACT', 'Loading requires distinct original stage membership')
    selected = set(occurrences)
    # Match the actual loader's original graph order, regardless of stage order.
    occurrences = tuple(n.occurrence_id for n in (*graph.nodes, *graph.jobs) if n.occurrence_id in selected)
    if graph.schema != 'demiflow.dataflow_graph.v5' or graph.program_loads is None:
        return None
    facts = graph.program_loads
    if set(facts) != {o for o, n in nodes.items() if n.program_ref is not None}:
        raise DataflowError('INVALID_CONTRACT', 'Loading facts do not cover original programs')
    for occurrence, fact in facts.items():
        validate_program_load_facts(fact)
        if fact.manifest_ref != nodes[occurrence].program_ref:
            raise DataflowError('INVALID_CONTRACT', 'Loading fact changed its original program ref')
    def json_peak(n):
        return 4096 + 4 * n + 3 * json_metadata_memory_bound(n)
    # The future pin consists of a fixed header and each original manifest's
    # code_identity, so the sum of complete manifest extents dominates it.
    # The loading subtree is authenticated and available without IO. It is
    # deliberately absent from the future code pin; exclude those exact bytes
    # rather than charging a second copy of source/material facts as code.
    pin = 1024 + sum(_loading_pin_bytes(fact, bounds) for fact in facts.values())
    bridge = 1024 + 1024 * len(nodes)
    metadata = json_peak(pin) + max(json_peak(bridge), json_peak(constants_ref.size_bytes),
        max((json_peak(f.manifest_ref.size_bytes) for f in facts.values()), default=0))
    retained = json_metadata_memory_bound(constants_ref.size_bytes) + json_metadata_memory_bound(pin)
    peak = metadata
    shared = {}
    private_peak = 0
    loaded_owners = set()
    for occurrence in occurrences:
        if occurrence not in facts:
            continue
        fact = facts[occurrence]
        if fact.decoder_profile != (LIVE_PROFILE if fact.mode == 'thread_live' else PROFILE) or fact.retained_bytes is None or fact.decode_peak_bytes is None:
            return None
        if fact.shared_owner is not None:
            from demiflow.execution.contracts.dataflow import shared_binding
            node = nodes[occurrence]
            binding = shared_binding(node.kernel.configuration, occurrence)
            if binding is None or binding['owner'] != fact.shared_owner:
                raise DataflowError('INVALID_CONTRACT', 'Loading sharing differs from sealed ownership')
            signature = (fact.payload_ref, fact.decoder_profile, fact.retained_bytes,
                         tuple(sorted(fact.source_refs.items())), tuple(binding['members']))
            previous = shared.setdefault(fact.shared_owner, signature)
            if previous != signature:
                raise DataflowError('INVALID_CONTRACT', 'Shared loading materials or proof conflict')
            if fact.shared_owner in loaded_owners:
                # Each member still authenticates its own manifest/source pin.
                peak = max(peak, retained + fact.decode_peak_bytes + json_peak(fact.manifest_ref.size_bytes))
                continue
            loaded_owners.add(fact.shared_owner)
        encoded = 0 if fact.payload_ref is None else fact.payload_ref.size_bytes
        transient = 3 * encoded + fact.decode_peak_bytes + json_peak(fact.manifest_ref.size_bytes)
        peak = max(peak, retained + transient)
        retained += program_retained_bound(fact)
        kernel = getattr(nodes[occurrence], 'kernel', None)
        config = {} if kernel is None else kernel.configuration
        if config.get('task_batch_rows') and fact.shared_owner is None:
            concurrency = config.get('concurrency', 1)
            if type(concurrency) is not int or concurrency <= 0:
                raise DataflowError('INVALID_CONTRACT', 'Private loading needs original bounded concurrency')
            private_peak += concurrency * transient
    peak = max(peak, retained + private_peak, retained + json_peak(constants_ref.size_bytes))
    if peak >= 2**63:
        return None
    return MappingProxyType({'loading_bytes': peak})
