"""Optional callback sampling, live output holding and historical readers.

New diagnostics never enter a recovery image or an execution authority.
The historical validators below retain their original read-only formats.
"""

from threading import Lock
from .diagnostic_buffer import DiagnosticBuffer

from demiflow.execution.contracts.dataflow_errors import DataflowError


_LIFECYCLE_FIELDS = ('created', 'started', 'stopped', 'closed',
                     'start_failed', 'stop_failed', 'close_failed')


def validated_lifecycle(value):
    if (type(value) is not dict or set(value) != set(_LIFECYCLE_FIELDS)
            or any(type(v) is not int or v < 0 for v in value.values())
            or any(value[ok] + value[bad] > value['created'] for ok, bad in
                   (('started', 'start_failed'), ('stopped', 'stop_failed'), ('closed', 'close_failed')))):
        raise DataflowError('INVALID_CONTRACT', 'invalid actor lifecycle observation')
    return dict(value)


def empty():
    return {'count': 0, 'total_ns': 0, 'min_ns': 0, 'max_ns': 0, 'miss': {}}


def validated(value):
    fields = {'count', 'total_ns', 'min_ns', 'max_ns', 'miss'}
    if (type(value) is not dict or set(value) - {'dead_batches', 'dead_batches_dropped'} != fields
            or any(type(value[k]) is not int or value[k] < 0 for k in fields - {'miss'})
            or type(value['miss']) is not dict or len(value['miss']) > 33
            or any(type(k) is not str or not k or len(k) > 128
                   or type(v) is not int or v < 0 for k, v in value['miss'].items())
            or sum(value['miss'].values()) > value['count']
            or value['min_ns'] > value['max_ns']
            or value['max_ns'] > value['total_ns']
            or value['count'] == 0 and any(value[k] for k in ('total_ns', 'min_ns', 'max_ns'))):
        raise DataflowError('INVALID_CONTRACT', 'invalid callback observation')
    dead = value.get('dead_batches', [])
    dropped = value.get('dead_batches_dropped', 0)
    if (type(dead) is not list or len(dead) > 32 or type(dropped) is not int or dropped < 0
            or any(type(item) is not dict or set(item) != {'reason', 'row_count', 'payload'}
                or type(item['reason']) is not str or not 1 <= len(item['reason']) <= 128
                or type(item['row_count']) is not int or item['row_count'] < 1
                or item['payload'] is not None and (type(item['payload']) is not str
                    or len(item['payload']) > 32768) for item in dead)
            or sum(len(item['payload'] or '') + 256 for item in dead) > 32768):
        raise DataflowError('INVALID_CONTRACT', 'invalid bounded dead batch observations')
    result = {**value, 'miss': dict(value['miss'])}
    if 'dead_batches' in value:
        result['dead_batches'] = [dict(item) for item in dead]
    return result


class CallbackObservations:
    """Borrow one optional instance sampler; retain only actual output holding."""
    def __init__(self, *, diagnostics=None, occurrence=None, assignment_epoch=None):
        self._diagnostics = diagnostics
        self._occurrence = occurrence
        self._epoch = assignment_epoch
        self._lock = Lock()
        self._held = None

    def should_sample(self, category):
        try:
            return self._diagnostics is not None and self._diagnostics.buffer.should_sample(category)
        except Exception:
            return False

    def callback(self, batch_size=1):
        return self.sample('callback_timing', batch_size)

    def sample(self, category, batch_size=1):
        if not self.should_sample(category):
            return None
        binding, epoch = self._diagnostics, self._epoch
        index = binding.occurrences.get(self._occurrence)
        if index is None or epoch is None:
            return None
        def observe(duration_ns, error_kind=0):
            binding.buffer.offer(index, category, duration_ns, batch_size, error_kind, epoch)
        return observe

    def hold_output(self, encoded_bytes):
        with self._lock:
            if self._held is not None:
                raise DataflowError('INTERNAL_PROTOCOL', 'a kernel output handoff is already occupied')
            self._held = encoded_bytes

    def release_output(self):
        with self._lock:
            self._held = None

    def output_handoff(self):
        with self._lock:
            return {'current': int(self._held is not None), 'encoded_bytes': self._held or 0}


def validated_node_counters(metrics, *, track_input_progress: bool = False):
    """Validate live fields against the original assignment's tracking bit."""
    fields = {'rows_input', 'rows_output'} if track_input_progress else {'rows_output'}
    if (type(track_input_progress) is not bool or type(metrics) is not dict or set(metrics) != fields
            or any(type(value) is not int or not 0 <= value < 2**63 for value in metrics.values())):
        raise DataflowError('INVALID_CONTRACT', 'node counters must match tracked nonnegative int63 fields')
    return dict(metrics)


def _historical_node_counters(metrics, *, allow_missing_input=True):
    """Original historical/internal nullable shape, never live wire admission."""
    if (type(metrics) is not dict or set(metrics) != {'rows_input', 'rows_output'}
            or type(metrics.get('rows_output')) is not int or not 0 <= metrics['rows_output'] < 2**63
            or not (allow_missing_input and metrics['rows_input'] is None)
            and (type(metrics['rows_input']) is not int or not 0 <= metrics['rows_input'] < 2**63)):
        raise DataflowError('INVALID_CONTRACT', 'node counters must be nonnegative int63 values')
    return dict(metrics)


def restore_node_metrics(image, *, action_id, graph, physical, store, bounds, control,
                         track_input_progress):
    """Read current authenticated frontiers within the original control account.

    Missing historical counters never establish zero. Chunk window counters
    serve checkpoint deltas and one-time resume subtraction; they cannot prove
    a complete cumulative prefix after older chunks have retired.
    """
    from contextlib import closing
    from demiflow.execution.contracts.dataflow_codec import compute_participant_id
    from demiflow.execution.contracts.recovery_contract import identity
    from demiflow.execution.journal.control_decode import ControlDecode
    from types import MappingProxyType
    from demiflow.execution.contracts.recovery_contract import identifier
    identifier(action_id)
    if (control.action_id != action_id or type(track_input_progress) is not bool
            or getattr(image, 'action_id', action_id) != action_id):
        raise DataflowError('FENCED', 'Restored metrics require their original action/control owner')
    participants, stages, unavailable = {}, {}, set()
    for stage in physical.stages:
        control.reserve_retained(stage.stage_id)
        stages[stage.stage_id] = stage
        for partition in stage.partitions:
            participant = compute_participant_id(stage.stage_id, partition)
            control.reserve_retained((participant, stage.stage_id, partition))
            participants[participant] = stage, partition
            for occurrence in stage.occurrences:
                key = occurrence, partition
                control.reserve_retained(key, copies=2)
                unavailable.add(key)
    chunk_image = image.schema == 'demiflow.dataflow_recovery_image.v6'
    restored, chunk_metrics = {}, {}
    if chunk_image:
        for work in image.cut.work_specs.values():
            stage = stages.get(work.stage_id)
            if stage is None or work.partition_id not in stage.partitions:
                raise DataflowError('FENCED', 'Restored metric work has no original sealed stage')
            participant = compute_participant_id(work.stage_id, work.partition_id,
                work_id=None if work.chunk is None else work.work_id)
            control.reserve_retained((participant, work.stage_id, work.partition_id))
            participants[participant] = stage, work.partition_id
            if work.chunk is not None and work.work_id in image.resume_work_ids:
                control.reserve_retained((work.work_id, {}))
                chunk_metrics[work.work_id] = {}
    frontiers, chunk_owners = {}, {}
    for contribution in image.contributions:
        if contribution.participant_id not in participants:
            raise DataflowError('FENCED', 'restored metric participant differs from physical plan')
        stage, partition = participants[contribution.participant_id]
        if chunk_image:
            work = image.cut.work_specs.get(contribution.work_id)
            if (work is None or contribution.cut_id != image.cut.cut_id
                    or compute_participant_id(work.stage_id, work.partition_id,
                        work_id=None if work.chunk is None else work.work_id) != contribution.participant_id):
                raise DataflowError('FENCED', 'Restored metric contribution differs from its exact original work')
        ref = contribution.operator_states.get(identity(['worker-frontier', partition]))
        if ref is None:
            continue
        if chunk_image and work.chunk is not None:
            unit = work.stage_id, partition
            if unit in chunk_owners and chunk_owners[unit] != work.work_id:
                raise DataflowError('FENCED', 'Multiple active chunks cannot overwrite the same original unit counters')
            control.reserve_retained((unit, work.work_id))
            chunk_owners[unit] = work.work_id
        control.reserve_retained((ref, partition, stage.occurrences), copies=2)
        frontiers.setdefault((ref, partition), set()).update(stage.occurrences)
    tracking = track_input_progress
    for (ref, partition), assigned in frontiers.items():
        if ref.size_bytes > bounds.max_state_bytes:
            raise DataflowError('BUDGET_EXCEEDED', 'Restored metric frontier exceeds original state bound')
        hold = control.acquire(4096, lane='control')
        if hold is None:
            raise DataflowError('BUDGET_EXCEEDED', 'Restored metric frontier has no original control room')
        raw = frontier = metrics = original = None
        try:
            port = ControlDecode(hold)
            port.reserve_raw(ref.size_bytes)
            with closing(store.read(ref, max_bytes=bounds.max_state_bytes)) as chunks:
                raw = b''.join(chunks)
            frontier = port.decode(raw)
            if type(frontier) is not dict or frontier.get('schema') not in (
                    'demiflow.worker-frontier.v3', 'demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
                raise DataflowError('INCOMPATIBLE_HISTORY', 'unknown worker completion frontier')
            if frontier['schema'] in ('demiflow.worker-frontier.v5', 'demiflow.worker-frontier.v6', 'demiflow.worker-frontier.v7'):
                from demiflow.execution.contracts.worker_frontier import worker_frontier_roots
                worker_frontier_roots(frontier, bounds=bounds)
            metrics = frontier.get('metrics', {})
            if type(metrics) is not dict or metrics and set(metrics) != assigned:
                raise DataflowError('FENCED', 'restored metric ownership differs from assigned stages')
            for occurrence, original in metrics.items():
                if frontier['schema'] == 'demiflow.worker-frontier.v3':
                    _historical_node_counters(original, allow_missing_input=False)
                value = _historical_node_counters({'rows_input': 0 if tracking else None,
                                                   'rows_output': original['rows_output']})
                key = occurrence, partition
                if key in restored and restored[key] != value:
                    raise DataflowError('FENCED', 'conflicting restored node counters')
                control.reserve_retained((key, value), copies=2)
                restored[key] = value
                owner = next((work_id for (stage_id, part), work_id in chunk_owners.items()
                    if part == partition and occurrence in stages[stage_id].occurrences), None)
                if owner is None:
                    unavailable.discard(key)
                elif owner in chunk_metrics:
                    chunk_metrics[owner][key] = value['rows_output']
        finally:
            raw = frontier = metrics = original = None
            hold.release()
    # Copies and the returned projection remain on the SAME original retained
    # hold. Only 03 installs them; failure leaves that hold with its original
    # owner. No temporary decode hold crosses this return boundary.
    control.reserve_retained((restored, chunk_metrics, unavailable), copies=2)
    return MappingProxyType(dict(action_id=action_id, control_owner=control,
        node_metrics=MappingProxyType({key: MappingProxyType(dict(value)) for key,value in restored.items()}),
        restored_chunk_metric_rows=MappingProxyType({key: MappingProxyType(dict(value)) for key,value in chunk_metrics.items()}),
        unavailable_node_metric_bases=frozenset(unavailable),
        restored_metric_output_baseline=sum(value['rows_output']
            for node in graph.nodes for (occurrence, _), value in restored.items()
            if occurrence == node.occurrence_id)))

class _ObservedTiming:
    def __init__(self, value):
        self.value = dict(value)

    def summary(self):
        # Older cut observations contain aggregates, not a histogram. The
        # observed maximum is an honest conservative quantile upper bound;
        # never fabricate samples or a finer histogram from an average.
        v = self.value
        upper = v['max_ns'] / 1e9 if v['count'] else None
        return {'count': v['count'], 'total_s': v['total_ns'] / 1e9,
                'p50_upper_s': upper, 'p95_upper_s': upper,
                'method': 'observed_maximum_upper_bound'}


def measured_memory(graph, physical, labels):
    """Join/reducer steps of the sealed plan granted less than their maximum-row window."""
    from demiflow.execution.contracts.relational_region import measured_relational_windows
    return [{'stage': labels.get(occurrence, occurrence), 'occurrence_id': occurrence, 'kind': kind,
             'granted_bytes': granted, 'preferred_bytes': preferred,
             'row_bytes_hint': physical.bounds.max_row_bytes * granted // preferred}
            for occurrence, kind, granted, preferred in measured_relational_windows(graph, physical)]


def _observation_totals(snapshot, occurrences):
    """An absent partition or an unknown old base cannot prove a full total."""
    unavailable = snapshot['unavailable_node_metric_bases']
    rows_input = rows_output = count = 0
    input_known = output_known = True
    for stage in snapshot['physical'].stages:
        for occurrence in stage.occurrences:
            if occurrence not in occurrences:
                continue
            for partition in stage.partitions:
                count += 1
                key = occurrence, partition
                value = snapshot['node_metrics'].get(key)
                if value is None:
                    input_known = output_known = False
                    continue
                if value['rows_input'] is None:
                    input_known = False
                else:
                    rows_input += value['rows_input']
                if key in unavailable:
                    output_known = False
                else:
                    rows_output += value['rows_output']
    return {'in': rows_input if count and input_known else None,
            'input_scope': 'attempt' if count and input_known else 'unavailable',
            'emitted': rows_output if count and output_known else None}


def observation_labels(journal, *, action_id, graph, bounds, memory_admission):
    """Validate original sealed labels using the caller's retained decode port.

    Return an immutable projection for explicit handoff to 03. Missing original
    labels remain None; they never establish stage counts or a zero baseline.
    """
    from types import MappingProxyType
    from demiflow.execution.contracts.recovery_contract import document
    facts = journal.source_binding(action_id + '-dataflow-sealed', memory_admission=memory_admission)
    labels = facts.get('observation_labels') if facts is not None else None
    if labels is None:
        return None
    nodes = {node.occurrence_id for node in graph.nodes}
    if (type(labels) is not dict or not set(labels) <= nodes
            or any(type(value) is not str or not value for value in labels.values())
            or len(set(labels.values())) != len(labels)):
        raise DataflowError('CORRUPT_ARTIFACT', 'Sealed observation labels differ from original graph')
    document(labels, bounds.max_control_bytes)
    memory_admission.admit_value(labels)
    return MappingProxyType(dict(labels))


def stream_observations(snapshot, stats):
    """Project the borrowed 03 snapshot synchronously, retaining no source view."""
    nodes = {node.occurrence_id: node for node in snapshot['graph'].nodes}
    labels = snapshot['labels'] or {}
    policies = {}
    # Order and names come from the SAME sealed graph, including repeated
    # occurrences. Source/terminal control nodes are not business stages.
    stages = {}
    for occurrence in nodes:
        if occurrence in labels:
            stages[labels[occurrence]] = _observation_totals(snapshot, (occurrence,))
    if not stages:
        stages['output'] = _observation_totals(snapshot, snapshot['graph'].terminals)
    stats.stages = stages
    for occurrence, node in nodes.items():
        name = labels.get(occurrence, occurrence)
        cfg = node.kernel.configuration
        if cfg.get('streaming_map'):
            policies[name] = {k: cfg[k] for k in ('concurrency', 'execution', 'callable_scope')}
            policies[name]['queue_depth'] = cfg.get('queue_depth') or cfg['concurrency']
            policies[name]['catch'] = list(cfg.get('catch', ()))
    stats.stage_policies = policies
    stats.metrics['stage_policies'] = policies
    # This explicit callback reads control facts only. Samples remain optional
    # and cannot imply a zero failure count, latency or token/cost total.
    stats.metrics['diagnostics'] = {'availability': snapshot['metadata']['diagnostics_availability']}
