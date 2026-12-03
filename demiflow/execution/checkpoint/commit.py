"""One prepare/publish/progress/ACK protocol inside the existing run driver."""
from dataclasses import asdict
from collections.abc import Mapping

from demiflow.data.datasink import WriteContext, Datasink
from demiflow.execution.contracts.recovery_contract import CommitContext, SourcePosition, RecoveryContractError, MAX_SINKS, MAX_STATES, document, identifier, validate_receipt, identity
from demiflow.execution.storage.state_artifacts import StateArtifacts


def fault_point(name, commit_id):
    """Internal fault-injection seam; never a pipeline recovery option."""


class CommitCoordinator:
    """Coordinates durable effects only; does not execute or schedule a graph."""
    def __init__(self, action):
        self.action = action
        self.run = action.context
        self.journal = self.run.journal
        self._artifacts = None

    @property
    def artifacts(self):
        if self._artifacts is None:self._artifacts = StateArtifacts(self.run)
        return self._artifacts

    def _context(self, commit_id):
        return WriteContext(**asdict(CommitContext(self.run.ref.run_id, self.action.action_id,
            commit_id, self.run.attempt, self.run.fence)))

    def commit(self, sequence, *, outputs, position, states=None, finalize_states=None, acknowledge=None,
               checkpoint=None):
        """outputs maps stable sink IDs to (native Datasink adapter, blocks).

        All staging and semantic state becomes durable before any sink publishes.
        On resume, prepared artifacts/receipts are authoritative; input computation
        is not repeated to invent the missing half of a partially committed unit.
        """
        self.run.check_stop()
        if not isinstance(position, SourcePosition):
            raise RecoveryContractError("A commit needs a fixed source position")
        if type(outputs) is not dict or len(outputs) > MAX_SINKS:
            raise RecoveryContractError("Invalid bounded sink set")
        states = {} if states is None else states
        if type(states) is not dict or len(states) > MAX_STATES:
            raise RecoveryContractError("State participant count exceeds budget")
        if not outputs and not states:
            raise RecoveryContractError("A commit needs a real output or state participant")
        for sink_id, (sink, _) in outputs.items():
            identifier(sink_id)
            for method in ("prepare", "commit", "inspect", "abort"):
                if not callable(getattr(sink, method, None)) or getattr(type(sink), method, None) is getattr(Datasink, method):
                    raise RecoveryContractError("Sink lacks native durable " + method)
        state_limit = self.run.limits['max_state_bytes']
        self._check_state_budget(states, state_limit)
        artifacts = self.artifacts if checkpoint is None else StateArtifacts(self.run, checkpoint=checkpoint)
        intent = dict(position=position.to_dict(), sinks=sorted(outputs), states=sorted(states),
                      requires_ack=acknowledge is not None)
        fact = self.journal.begin_commit(self.run.fence, self.action.action_id, sequence, intent)
        context = self._context(fact["commit_id"])
        initial_dispatch = False
        fault_point("after_intent", context.commit_id)
        if fact["status"] == "pending":
            prepared = {}
            for sink_id, (sink, blocks) in outputs.items():
                # Preparation may execute ordinary operators and reserve budgets.
                # It cannot publish, and must not hold the publication transaction.
                with self.journal.execution_guard(self.run.fence):
                    pass
                prepared[sink_id] = sink.prepare(blocks, context)
            final_states = states
            if finalize_states is not None:
                from demiflow.execution.contracts.dataflow import _json_map, thaw_json
                final_states = finalize_states(context, _json_map(prepared, 'prepared sinks'))
                if not isinstance(final_states, Mapping) or set(final_states) != set(states):
                    raise RecoveryContractError('Final state participants differ from the original intent')
                final_states = thaw_json(_json_map(thaw_json(final_states), 'final states'))
            self._check_state_budget(final_states, state_limit)
            state_refs = {key: artifacts.put(key, value) for key, value in final_states.items()}
            fault_point("after_prepare_before_record", context.commit_id)
            descriptor = dict(sinks=prepared, state=state_refs)
            initial_dispatch = self.journal.prepare_commit(self.run.fence, context.commit_id, descriptor) is True
            fault_point("after_prepared", context.commit_id)
            fact = self.journal.execution_commit(context.commit_id)
        result = self._finish(fact, {key: value[0] for key, value in outputs.items()}, acknowledge,
                              initial_dispatch=initial_dispatch)
        return result

    @staticmethod
    def _check_state_budget(states, limit):
        if sum(len(document(value, limit)) for value in states.values()) > limit:
            raise RecoveryContractError('Aggregate actor state exceeds byte budget')

    def recover(self, sinks, *, acknowledge=None, skip_acked=False, select_sinks=None):
        """Reconcile prepared units before any source/actor resumes.

        The internal dataflow caller may project each original phase's sink
        adapters from its recorded intent; `_finish` still checks exact identity.
        Other callers retain the fixed sink set supplied for their native scope.
        """
        return list(self.iter_recover(sinks, acknowledge=acknowledge, skip_acked=skip_acked,
                                      select_sinks=select_sinks))

    def iter_recover(self, sinks, *, acknowledge=None, skip_acked=False, select_sinks=None):
        """Reconcile one original indexed fact at a time for 13's recovery.

        The public list method above retains its contract. The driver needs
        only the latest ACK and must not collect every prior prepared document.
        """
        facts = self.journal.iter_execution_commits(self.action.action_id)
        primary = None
        try:
            for fact in facts:
                if fact["status"] == "pending" or (skip_acked and fact["status"] == "acked"):
                    yield fact
                    continue
                selected = sinks if select_sinks is None else select_sinks(fact, sinks)
                yield self._finish(fact, selected, acknowledge)
        except BaseException as error:
            primary = error
            raise
        finally:
            close = getattr(facts, 'close', None)
            if close is not None:
                try:
                    close()
                except BaseException as cleanup:
                    if primary is None:
                        raise
                    primary.add_note('Original commit reader cleanup failed: ' + str(cleanup))

    def inspect_completed(self, fact, sinks, *, inspect_state=True):
        """Read-only verification; never reacquires or uses a former owner lease.

        Completion proofs are immutable. Missing bytes or inconsistent native
        states are integrity failures, never invitations to repair a done task.
        """
        if (fact['status'] != 'acked' or fact['prepared'] is None
                or fact['action_id'] != self.action.action_id
                or fact['commit_id'] != identity([self.run.ref.run_id, self.action.action_id, fact['sequence']])):
            raise RecoveryContractError('Completion has inconsistent native commit state or identity')
        context = self._context(fact['commit_id'])
        if (set(sinks) != set(fact['intent']['sinks']) or set(sinks) != set(fact['receipts'])
                or set(sinks) != set(fact['prepared']['sinks'])
                or set(fact['prepared']['state']) != set(fact['intent']['states'])):
            raise RecoveryContractError('Completion participant set differs')
        if fact['prepared'].get('raw_acquisitions'):
            raise RecoveryContractError('Retired queue acquisition history cannot be resumed')
        if inspect_state:
            refs = self._generation_state_refs(fact)
            for reference in (fact['prepared']['state'].values() if refs is None else refs):
                self.artifacts.read(reference)
        for sink_id, sink in sinks.items():
            from demiflow.execution.outputs.sinks import publication_has_no_lookup, inspect_recorded_publication
            prepared = fact['prepared']['sinks'][sink_id]
            receipt = (inspect_recorded_publication(sink, prepared, context, fact['receipts'][sink_id])
                       if publication_has_no_lookup(sink, prepared) else sink.inspect(prepared, context))
            receipt = validate_receipt(receipt, context, sink_id)
            if receipt != fact['receipts'][sink_id]:
                raise RecoveryContractError('Completed receipt differs from artifact evidence')
        return fact

    def _generation_state_refs(self, fact):
        reader = getattr(self.journal, 'recovery_state_refs', None)
        return reader(self.action.action_id, fact['commit_id']) if reader is not None else None

    def _finish(self, fact, sinks, acknowledge, *, initial_dispatch=False):
        context = self._context(fact["commit_id"])
        if (fact['action_id'] != self.action.action_id
                or fact['commit_id'] != identity([self.run.ref.run_id, self.action.action_id, fact['sequence']])):
            raise RecoveryContractError("Recovery commit belongs to a different action or sequence")
        if set(sinks) != set(fact["intent"]["sinks"]):
            raise RecoveryContractError("Recovery sink set differs")
        if bool(acknowledge is not None) != fact["intent"]["requires_ack"]:
            raise RecoveryContractError("Recovery source ACK contract differs")
        if fact['status'] == 'acked':
            return self.inspect_completed(fact, sinks)
        prepared = fact["prepared"]
        if (prepared is None or set(prepared['sinks']) != set(sinks)
                or not set(fact['receipts']) <= set(sinks)
                or set(prepared['state']) != set(fact['intent']['states'])):
            raise RecoveryContractError("Recovery participant set differs")
        if prepared.get('raw_acquisitions'):
            raise RecoveryContractError('Retired queue acquisition history cannot be resumed')
        refs = self._generation_state_refs(fact) if fact['status'] == 'acked' else None
        for reference in (prepared['state'].values() if refs is None else refs):
            self.artifacts.read(reference)
        # Even confirmed receipts are inspected, so corruption cannot turn into
        # a silently skipped source prefix.
        for sink_id, sink in sinks.items():
            self.run.check_stop()
            guard = getattr(self.journal, 'publication_guard', self.journal.execution_guard)
            with guard(self.run.fence) as publication_db:
                from demiflow.execution.outputs.sinks import publication_has_no_lookup, inspect_recorded_publication
                no_lookup = publication_has_no_lookup(sink, prepared['sinks'][sink_id])
                if no_lookup:
                    recorded = fact['receipts'].get(sink_id)
                    if recorded is not None:
                        receipt = inspect_recorded_publication(sink, prepared['sinks'][sink_id], context, recorded)
                    elif initial_dispatch:
                        receipt = None
                    else:
                        from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
                        raise UnresolvedCommit('Write callback lost its original first-dispatch qualification')
                else:
                    receipt = sink.inspect(prepared["sinks"][sink_id], context)
                if receipt is None:
                    if sink_id in fact["receipts"]:
                        raise RecoveryContractError("Previously committed sink data disappeared")
                    from demiflow.execution.outputs.sinks import publication_absence_is_verified
                    # A legacy guard holding a DB transaction cannot persist a
                    # claim before the external effect. It grants no recovered
                    # first attempt; the current store's publication lease
                    # deliberately yields None and uses an independent commit.
                    first_dispatch = (self.journal.claim_publication_dispatch(
                        self.run.fence, context.commit_id, sink_id)
                        if publication_db is None else False)
                    if (not initial_dispatch and not first_dispatch
                            and not publication_absence_is_verified(sink, prepared['sinks'][sink_id])):
                        from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
                        raise UnresolvedCommit('Original publication has no inspect evidence proving absence')
                    fault_point("before_sink_commit", context.commit_id)
                    receipt = sink.commit(prepared["sinks"][sink_id], context)
                    fault_point("after_sink_commit_before_receipt", context.commit_id)
                    verified = receipt if no_lookup else sink.inspect(prepared['sinks'][sink_id], context)
                    if verified is None or verified != receipt:
                        from demiflow.execution.contracts.recovery_contract import UnresolvedCommit
                        raise UnresolvedCommit('Sink publication returned without matching inspect evidence')
                receipt = validate_receipt(receipt, context, sink_id)
                if publication_db is None:
                    with self.journal.execution_guard(self.run.fence) as db:
                        self.journal.publish_receipt(db, context.commit_id, sink_id, receipt)
                else:
                    self.journal.publish_receipt(publication_db, context.commit_id, sink_id, receipt)
            fault_point("after_sink_receipt", context.commit_id)
        # Every publication call has returned; only its removed private staging
        # registrations are eligible. Durable receipts and prepared data stay.
        from demiflow.execution.outputs.object_sink import ObjectRowsSink
        for sink in sinks.values():
            participants = ([sink.rows, *sink.object_sinks.values()]
                            if type(sink) is ObjectRowsSink else [sink])
            for participant in participants:
                marker = getattr(participant, '_marker', None)
                if marker is not None:
                    path = marker(context)
                    self.run.release_temporaries([path.with_name(path.name + '.staging')])
        self.journal.confirm_commit(self.run.fence, context.commit_id,
            expected="prepared", status="data_committed")
        fault_point("after_data_committed", context.commit_id)
        self.journal.confirm_commit(self.run.fence, context.commit_id,
            expected="data_committed", status="checkpoint_committed")
        fault_point("after_checkpoint_committed", context.commit_id)
        if fact["status"] != "acked":
            self.run.check_stop()
            if acknowledge is not None:
                with self.journal.execution_guard(self.run.fence):
                    acknowledge(SourcePosition(**fact["intent"]["position"]), context)
                fault_point("after_ack_before_record", context.commit_id)
            self.journal.confirm_commit(self.run.fence, context.commit_id,
                expected="checkpoint_committed", status="acked")
        fault_point("after_acked", context.commit_id)
        return self.journal.execution_commit(context.commit_id)


def commit_write_context(action, commit_id):
    """The write context a sink's ``inspect`` expects for one recorded commit."""
    return CommitCoordinator(action)._context(commit_id)
