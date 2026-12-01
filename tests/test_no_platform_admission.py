"""Platform provenance cannot authorize or refuse an original business contract."""
import copy
import json
from types import SimpleNamespace

import pytest

from demiflow.execution.contracts.recovery_contract import RecoveryContractError, identity, document
from demiflow.execution.pipeline.run_context import RunContext
from demiflow.execution.journal.run_journal import RunJournal











def test_resume_uses_original_configuration_without_current_source_scan(tmp_path, monkeypatch):
    from demiflow.execution.seal import program_identity as recovery_identity
    with pytest.raises(RuntimeError,match='interrupt'):
        with RunContext.start(tmp_path/'run',entry_identity='business') as run:
            original=run.journal.recovery_identity()
            reference=run.ref
            raise RuntimeError('interrupt')
    monkeypatch.setattr(recovery_identity,'platform_identity',lambda: (_ for _ in ()).throw(AssertionError('resume scanned platform')))
    with pytest.raises(RecoveryContractError,match='entry identity'):
        with RunContext.resume(reference,entry_identity='changed'): pass
    with RunContext.resume(reference,entry_identity='business') as run:
        assert run.journal.recovery_identity()==original
        assert run.ref==reference
    assert RunJournal(reference.directory).execution_status()['status']=='succeeded'

















@pytest.mark.parametrize('changes',[{'format':99},{'format':True},{'stream_protocol':'unknown'}])
def test_resume_rejects_unknown_durable_protocol_before_attempt(tmp_path,changes):
    from demiflow.execution.contracts.recovery_contract import RunRef
    target=tmp_path/'run';target.mkdir();journal=RunJournal(target)
    configuration=dict(format=1,stream_protocol='aligned-barrier-v2',run_id='r'+'1'*24,
        platform_revision='unrelated',limits=dict(max_control_bytes=8*1024**2,max_commits=1024,admission_timeout_s=30))
    configuration.update(changes)
    journal.initialize(dict(run_id=configuration['run_id'],object_locations=[]),attempts=True)
    journal.claim_execution(configuration,'f'+'1'*32)
    before=journal.execution_status()
    with pytest.raises(RecoveryContractError,match='Unsupported or missing runtime'):
        RunContext.resume(RunRef(str(target),configuration['run_id']))
    with pytest.raises(RecoveryContractError,match='Unsupported or missing runtime'):
        with RunContext(target,resume=True):
            pytest.fail('unsupported protocol entered runtime')
    assert journal.execution_status()==before
    assert journal.recovery_identity()==configuration


@pytest.mark.parametrize('changes',[{'format':999},{'stream_protocol':'unknown'}])
def test_manager_rejects_unknown_protocol_before_dispatch_or_attempt(tmp_path,monkeypatch,changes):
    from types import SimpleNamespace
    from demiflow.forge.runs import manager

    import demiflow.workbench.worker as worker
    run_id='r'+'4'*24
    target=manager.directory(tmp_path,run_id);target.mkdir(parents=True)
    journal=RunJournal(target)
    configuration=dict(format=1,stream_protocol='aligned-barrier-v2',run_id=run_id,
        platform_revision='unrelated',limits=dict(max_control_bytes=8*1024**2,max_commits=1024,admission_timeout_s=30))
    configuration.update(changes)
    journal.initialize(dict(run_id=run_id,object_locations=[]),attempts=True)
    journal.claim_execution(configuration,'f'+'2'*32)
    before=journal.execution_status()
    authority=SimpleNamespace(require=lambda *a,**k:None)
    monkeypatch.setattr(worker,'operation',lambda *a,**k:pytest.fail('protocol reached dispatch'))
    with pytest.raises(RecoveryContractError,match='Unsupported or missing runtime'):
        manager.resume(tmp_path,run_id,expected='d',expected_attempt=1,authority=authority)
    # Private worker dispatch is also fenced before any cleanup/index/attempt work.
    monkeypatch.setattr(manager,'_load',lambda *a,**k:(target,{}))
    with pytest.raises(RecoveryContractError,match='Unsupported or missing runtime'):
        manager._resume(tmp_path,run_id,expected='d',expected_attempt=1,authority=authority)
    assert journal.execution_status()==before
    assert journal.recovery_identity()==configuration
