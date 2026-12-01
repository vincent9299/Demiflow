"""Read original graph-write scopes; target checks stay with module 12.

The result pointer selects an immutable original ACK. Reading or admitting a
prepared target never records a receipt, reconciles a write or runs user code.
"""
from demiflow.execution.contracts.errors import PublicationMismatch, PreparedPublicationUnresolved
from demiflow.execution.contracts.recovery_contract import RecoveryContractError
from demiflow.execution.journal.publication_facts import (
    observation_action, _publication_snapshot,
)
from demiflow.execution.journal.run_reader import _ReadonlyJournal, _check_deadline


def _facts(journal, output, report_digest):
    from demiflow.execution.journal.dataflow_stage_facts import stage_binding, iter_graph_write_facts
    from demiflow.execution.seal.sealed_plans import sealed_read_bounds
    parent = output['parent_action_id']
    grants = journal.source_binding(parent + '-write-target-grants')
    if grants is None:
        return None, None
    if output.get('publication') == 'graph_write_permission_v1':
        matches = [(key, grant) for key, grant in grants.items()
                   if grant['output'].get('permission_ref') == output['permission_ref']]
        if len(matches) != 1:
            raise PublicationMismatch('Output permission has no unique original compiled occurrence')
        node, grant = matches[0]
        actual = grant['output']
        if (actual.get('occurrence_id') != node or actual.get('node_id') != node
                or any(output.get(key) != value for key, value in actual.items()
                       if key not in {'node_id', 'occurrence_id'})):
            raise PublicationMismatch('Output permission differs from its sealed host target grant')
    else:
        node = output['occurrence_id']
        actual = output
    grant = grants.get(node)
    if (grant is None or any(actual.get(k) != v for k, v in grant['output'].items())
            or actual['node_id'] != node):
        raise PublicationMismatch('Output differs from its sealed host target grant')
    if (journal.source_binding(parent + '-dataflow-sealed') is None
            or journal.source_binding(parent + '-identity-bridge') is None):
        return grant, None  # Preparation is not yet an execution/publication fact.
    _, bridge = stage_binding(journal, journal.directory, parent, node, report_digest)
    if bridge['report_node_id'] != output.get('permission_ref', node):
        raise PublicationMismatch('Graph write report occurrence changed')
    entries = iter_graph_write_facts(journal, parent, {node: actual['commit_scope']}, bounds=sealed_read_bounds())
    return grant, entries


def _pointer(output, entry):
    return dict(parent_action_id=output['parent_action_id'], occurrence_id=output['occurrence_id'],
                scope_id=entry['scope_id'], commit_id=entry['commit_id'],
                ordinal=entry['declaration']['request']['ordinal'])


def _verified_graph_write(directory, output, *, report_digest, attempt=None,
                              recover=False, require_current_head=False, deadline=None,
                              metadata_reader=None):
    """Verify one original ACK, preserving a historical attempt's fixed pointer."""
    from demiflow.execution.outputs.target_grants import verify_write_fact
    node = output.get('permission_ref') or output['occurrence_id']
    before, _, selected = _publication_snapshot(directory, node, attempt, deadline)
    stored = selected.get('recovered_result') or selected.get('result')
    historical = before['current_attempt'] is not None and before['attempt'] != before['current_attempt']
    pointer = stored.get('write_fact') if stored is not None and (historical or not recover and before['retained_from_attempt'] is None) else None
    if historical and pointer is None:
        return None
    journal = _ReadonlyJournal(directory, attempt=before['attempt'], deadline=deadline)
    grant, entries = _facts(journal, output, report_digest)
    if entries is None:
        return None
    actual = grant['output']
    latest = None
    try:
        for entry in entries:
            _check_deadline(deadline)
            if entry['status'] == 'acked' and (pointer is None or _pointer(actual, entry) == pointer):
                latest = entry
    finally:
        entries.close()
    if latest is None:
        if pointer is not None:
            raise PublicationMismatch('Recorded result has no original graph-write ACK')
        return None
    fact = journal.execution_commit(latest['commit_id'])
    if fact is None or fact['status'] != 'acked' or fact['action_id'] != latest['scope_id']:
        raise PublicationMismatch('Graph write lost its original ACK')
    action = observation_action(journal, latest['scope_id'], latest['declaration'])
    result = verify_write_fact(action, actual, latest, fact, require_current_head=require_current_head,
                               deadline=deadline, metadata_reader=metadata_reader, check_deadline=_check_deadline)
    # The selected ACK and prepared proof are immutable. Other nodes may
    # progress while target metadata is read; a global event revision is not
    # this publication's identity. Historical selection already fixed its
    # original scope/commit pointer above.
    if journal.execution_commit(latest['commit_id']) != fact:
        raise PublicationMismatch('Original graph-write fact changed while reading')
    _check_deadline(deadline)
    if result is None:
        declaration = latest['declaration']
        if (declaration['request']['scope'] != 'whole'
                and not declaration['batch']['finish']):
            return None
        return dict(kind='no_effect', write_fact=_pointer(actual, latest))
    return dict(result, action_id=node, write_fact=_pointer(actual, latest),
                receipt=latest['receipt'], recording=None, result_kind='result')


def verify_graph_write_output(directory, output, *, report_digest, attempt=None,
                              recover=False, require_current_head=False, deadline=None,
                              metadata_reader=None):
    result = _verified_graph_write(directory, output, report_digest=report_digest, attempt=attempt,
        recover=recover, require_current_head=require_current_head, deadline=deadline,
        metadata_reader=metadata_reader)
    return None if result is not None and result['kind'] == 'no_effect' else result


def verify_graph_write_no_effect(directory, output, *, report_digest, attempt=None, deadline=None,
                                 metadata_reader=None):
    """Original ACKed empty-selection/finish proof, never a published result."""
    result = _verified_graph_write(directory, output, report_digest=report_digest,
        attempt=attempt, deadline=deadline, metadata_reader=metadata_reader)
    return result is not None and result['kind'] == 'no_effect'


def admit_graph_write_target(directory, output, *, report_digest, attempt=None, deadline=None,
                             metadata_reader=None):
    """Check prepared/ACKed target ownership before original recovery resumes."""
    from demiflow.execution.outputs.target_grants import (
        prepare_write_target, inspect_write_fact, verify_write_fact,
    )
    journal = _ReadonlyJournal(directory, attempt=attempt, deadline=deadline)
    grant, entries = _facts(journal, output, report_digest)
    if entries is None:
        return False
    actual = grant['output']
    latest = None
    try:
        for entry in entries:
            _check_deadline(deadline)
            latest = entry
    finally:
        entries.close()
    if latest is not None:
        fact = journal.execution_commit(latest['commit_id']) if latest['commit_id'] else None
        if fact is not None and fact['prepared'] is not None:
            action = observation_action(journal, latest['scope_id'], latest['declaration'])
            try:
                receipt = inspect_write_fact(action, actual, latest, fact, check_stop=lambda: _check_deadline(deadline))
            except RecoveryContractError as exc:
                raise PreparedPublicationUnresolved(str(exc)) from exc
            if receipt is not None:
                # Still only admission: a prepared effect does not become an ACK.
                observed = dict(latest, receipt=receipt)
                result = verify_write_fact(action, actual, observed, fact, require_current_head=True,
                                  deadline=deadline, metadata_reader=metadata_reader, check_deadline=_check_deadline)
                if result is not None:
                    return True
        if latest['declaration']['request']['ordinal']:
            confirmed = verify_graph_write_output(directory, output, report_digest=report_digest,
                attempt=attempt, recover=True, require_current_head=True, deadline=deadline,
                metadata_reader=metadata_reader)
            if confirmed is not None:
                return True
    if prepare_write_target(grant['output']) != grant:
        raise PublicationMismatch('Prepared target changed outside its original write')
    return True
