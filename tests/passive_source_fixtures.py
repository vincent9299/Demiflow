"""Capture the original 06 source facts before moving their 05-owned slice."""
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from demiflow.data.sources import LanceSource, KeyedSource, UnionSource, MaterializedSource, ItemsSource, PlanInput
from demiflow.data.plan import LogicalPlan
from demiflow.data.native_options import parse_native_options
from demiflow.lance.model import LanceScanSpec, LanceVectorSearchSpec
from demiflow.execution.seal.plan_facts import source_facts
from demiflow.execution.contracts.recovery_contract import document

URI='/tmp/demiflow-relay-c-declaration-only.lance'
class ScanSubclass(LanceScanSpec): pass
class SourceSubclass(LanceSource): pass

def cases():
    plain=LanceSource(LanceScanSpec(URI))
    leaf=PlanInput(ItemsSource(({'id':1},)),LogicalPlan())
    return {
      'scan-default': lambda:plain,
      'scan-pinned-all-parameters':lambda:LanceSource(LanceScanSpec(URI,version=7,columns=('b','a'),filter='a >= 2',limit=9,batch_size=3,batch_readahead=4,fragment_readahead=5)),
      'scan-projection-order':lambda:LanceSource(LanceScanSpec(URI,projection=(('z','a+1'),('a','b')))),
      'scan-request-policy':lambda:replace(plain,request_policy='bounded-policy'),
      'scan-empty-storage-options':lambda:LanceSource(LanceScanSpec(URI,storage_options={})),
      'reject-storage-options':lambda:LanceSource(LanceScanSpec(URI,storage_options={'region':'example'})),
      'reject-native-options':lambda:replace(plain,native_options=parse_native_options({'ray':{'worker_resources':{'cpu':2}}},family='source')),
      'reject-query-subclass':lambda:LanceSource(ScanSubclass(URI)),
      'reject-source-subclass':lambda:SourceSubclass(LanceScanSpec(URI)),
      'reject-vector-query':lambda:LanceSource(LanceVectorSearchSpec(URI,(1.,2.),'vector',2)),
      'reject-unknown-source':lambda:ItemsSource(()),
      'reject-version-zero':lambda:LanceSource(LanceScanSpec(URI,version=0)),
      'reject-limit-zero':lambda:LanceSource(LanceScanSpec(URI,limit=0)),
      'reject-batch-size-zero':lambda:LanceSource(LanceScanSpec(URI,batch_size=0)),
      'reject-batch-readahead-zero':lambda:LanceSource(LanceScanSpec(URI,batch_readahead=0)),
      'reject-fragment-readahead-zero':lambda:LanceSource(LanceScanSpec(URI,fragment_readahead=0)),
      'reject-projection-columns':lambda:LanceSource(LanceScanSpec(URI,columns=('a',),projection={'z':'a+1'})),
      'join':lambda:KeyedSource('join',leaf,('id',),right=leaf,right_on=('key',),how='left',suffix='_r',chunk_bytes=4096),
      'groups':lambda:KeyedSource('groups',leaf,('id',),max_rows=3,output='arrow',chunk_bytes=4096),
      'reduce':lambda:KeyedSource('reduce',leaf,('id',),initial={'sum':0},reducer_kwargs={'scale':2},chunk_bytes=4096),
      'union':lambda:UnionSource((leaf,leaf),ordered=True),
      'materialized':lambda:MaterializedSource(object(),row_count=99),
      'reject-unknown-keyed-kind':lambda:KeyedSource('unknown',leaf,('id',)),
    }

def capture():
    values={}
    for name,make in cases().items():
      try:
        value=source_facts(make()); raw=document(value)
        values[name]={'canonical':raw.decode(),'sha256':hashlib.sha256(raw).hexdigest()}
      except Exception as exc:
        values[name]={'error':type(exc).__module__+'.'+type(exc).__qualname__,'message':str(exc)}
    return values

if __name__=='__main__':
    import demiflow
    root=Path(sys.argv[1]).resolve();assert Path(demiflow.__file__).resolve().is_relative_to(root)
    result={'baseline_commit':subprocess.check_output(['git','-C',str(root),'rev-parse','HEAD'],text=True).strip(),
      'baseline_tree':subprocess.check_output(['git','-C',str(root),'rev-parse','HEAD^{tree}'],text=True).strip(),
      'fixture_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'package_path':demiflow.__file__,'values':capture()}
    print(json.dumps(result,ensure_ascii=False,indent=2))
