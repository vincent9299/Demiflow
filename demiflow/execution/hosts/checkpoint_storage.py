"""One bounded original storage-pause route per physical host connection."""
from ..contracts.checkpoint_storage_control import (
    decode_checkpoint_storage_command, decode_checkpoint_storage_event,
)
from ..contracts.dataflow_errors import DataflowError


class StoragePauseRoute:
    """Volatile routing only; the journal separately confirms eligibility."""
    def __init__(self, bounds):
        self.bounds = bounds
        self.command = self.resume_command = None
        self.quiesced = self.resumed = self.last_completed = None

    def request(self, value, *, current_work):
        command = decode_checkpoint_storage_command(value, bounds=self.bounds)
        if command['kind'] == 'checkpoint_storage_pause':
            if self.command is not None:
                if command != self.command:
                    raise DataflowError('FENCED', 'Storage pause retry changes its original owner or deadline')
            else:
                if self.last_completed is not None and command['pause_id'] == self.last_completed[0]['pause_id']:
                    raise DataflowError('FENCED', 'Retired storage pause cannot be reopened')
                if (command['work_id'], command['assignment_epoch']) != (current_work or (None, None)):
                    raise DataflowError('FENCED', 'Storage pause differs from the actual current work')
                self.command = command
        else:
            original = self.command
            if original is None and self.last_completed is not None and command == self.last_completed[1]:
                return command
            if original is None or any(command[key] != original[key] for key in
                    ('pause_id', 'work_id', 'assignment_epoch', 'expected_revision', 'confirmed_commit_id')):
                raise DataflowError('FENCED', 'Storage resume has no original physical pause route')
            if command['deadline_ms'] > original['deadline_ms']:
                raise DataflowError('FENCED', 'Storage resume cannot extend the original pause allowance')
            if self.resume_command is not None and command != self.resume_command:
                raise DataflowError('FENCED', 'Storage resume retry changes its original command')
            self.resume_command = command
        return command

    def observe(self, event):
        facts = decode_checkpoint_storage_event(event, bounds=self.bounds)
        if (self.command is None and self.last_completed is not None
                and event.kind == 'checkpoint_storage_resumed' and facts == self.last_completed[2]
                and (event.work_id, event.assignment_epoch) == (
                    self.last_completed[0]['work_id'], self.last_completed[0]['assignment_epoch'])):
            return facts
        if (self.command is None or facts['pause_id'] != self.command['pause_id']
                or (event.work_id, event.assignment_epoch)
                != (self.command['work_id'], self.command['assignment_epoch'])):
            raise DataflowError('FENCED', 'Storage observation has no matching original pause route')
        if event.kind == 'checkpoint_storage_quiesced':
            if self.quiesced is not None and facts != self.quiesced:
                raise DataflowError('FENCED', 'Storage pause changed its original physical observation')
            self.quiesced = facts
        else:
            if self.resume_command is None:
                raise DataflowError('FENCED', 'Storage resumed without its original resume command')
            if self.quiesced is not None and any(facts[key] != self.quiesced[key]
                    for key in ('store_id', 'lease_identity')):
                raise DataflowError('FENCED', 'Storage resumed on a different physical object')
            if self.resumed is not None and self.resumed != facts:
                raise DataflowError('FENCED', 'Storage resume changed its original observation')
            self.resumed = facts
        return facts

    def acknowledge_resumed(self, event):
        facts = self.observe(event)
        if event.kind != 'checkpoint_storage_resumed':
            raise DataflowError('INVALID_CONTRACT', 'Only actual resume can retire a storage pause route')
        if self.command is not None:
            self.last_completed = self.command, self.resume_command, facts
            self.command = self.resume_command = self.quiesced = self.resumed = None
