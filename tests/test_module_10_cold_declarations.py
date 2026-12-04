"""M04-D16-OPERATOR-FACTS: cold queries must not import live search owners."""
from pathlib import Path
import os
import subprocess
import sys
import pytest


@pytest.mark.parametrize('query', ['empty', 'ordinary', 'cache_factory'])
def test_unrelated_declaration_queries_do_not_load_search(query):
    root=Path(__file__).resolve().parents[1]
    script='''
import sys
from demiflow.data.plan import CallableSpec, MapOp
from demiflow.execution.operator_bindings.passive_facts import operator_declaration_facts
from demiflow.execution.operator_bindings.declaration_facts import native_variant
from demiflow.execution.operator_bindings.process_lifecycle import declaration_requirements
from demiflow.execution.operator_bindings.dataflow_model_factory import CacheFactory
from demiflow.planning.dataflow_policy import resolve_runtime_policy
_, bounds=resolve_runtime_policy({}, {},provider='local')
query=sys.argv[1]
if query=='empty':
    facts=operator_declaration_facts(None,bounds=bounds,concurrency=1)
    assert facts['declaration'] is None
elif query=='ordinary':
    facts=operator_declaration_facts(MapOp(CallableSpec.create(lambda row:row)),bounds=bounds,concurrency=1)
    assert facts['declaration'] is None
else:
    declaration=CallableSpec.create(CacheFactory)
    assert native_variant(None,declaration,bounds=bounds) is None
    assert declaration_requirements(declaration,bounds=bounds)==()
assert 'demiflow.execution.operator_bindings.dataflow_search' not in sys.modules
assert 'demiflow.collect.native_search.runtime' not in sys.modules
'''
    done=subprocess.run([sys.executable,'-P','-B','-c',script,query],cwd=root,
        env={**os.environ,'PYTHONPATH':str(root),'PYTHONDONTWRITEBYTECODE':'1'},
        capture_output=True,text=True,timeout=30)
    assert done.returncode==0,done.stdout+done.stderr
