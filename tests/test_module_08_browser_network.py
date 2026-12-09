"""Real original-unit isolation before the authenticated business exec gate."""
import asyncio
import json
import os
import sys
import time
import pytest

from test_module_08_guarded_process import original, physical_contract


def test_isolated_original_child_and_descendant_cannot_send_or_escape(original):
    script = """
import ctypes,json,os,socket,subprocess,sys
blocked=[]
for family in (socket.AF_INET,socket.AF_INET6,socket.AF_PACKET,socket.AF_NETLINK):
 for kind in (socket.SOCK_STREAM,socket.SOCK_DGRAM):
  try:
   connection=socket.socket(family,kind);connection.close()
  except OSError: blocked.append((family,kind))
left,right=socket.socketpair()
left.send(b'local');assert right.recv(5)==b'local'
left.close();right.close()
libc=ctypes.CDLL(None,use_errno=True)
assert libc.unshare(0x40000000)==-1
assert libc.setns(-1,0)==-1
ns=os.readlink('/proc/self/ns/net')
child=subprocess.check_output([sys.executable,'-c',
 'import os;print(os.readlink("/proc/self/ns/net"))']).decode().strip()
status=open('/proc/self/status').read()
assert 'CapEff:\t0000000000000000' in status
assert 'CapBnd:\t0000000000000000' in status
assert 'NoNewPrivs:\t1' in status
print(json.dumps(dict(blocked=len(blocked),namespace=ns,descendant=child)),flush=True)
"""
    async def run():
        handle=await original.control.spawn_ipc([sys.executable,'-B','-c',script],
            cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,
            limit=4096,deadline=time.monotonic()+10,network_policy='deny_external_v1')
        try:
            from demiflow.execution.contracts.browser_network import validate_network_binding
            binding=validate_network_binding(handle.network_binding,birth=handle.birth,
                occurrence_id='c'*64,bounds=original.control._assignment.bounds)
            reply=json.loads(await handle.stdout.readline(deadline=time.monotonic()+10))
            assert reply['blocked']==8
            assert reply['namespace']==reply['descendant']=='net:['+binding['isolation_id'][4:]+']'
            assert reply['namespace']!=os.readlink('/proc/self/ns/net')
            assert binding['child_intent']['intent_id']==handle.intent_id
            assert len(original.journal.births)==1
        finally:
            await original.control.close(handle,shutdown_timeout_s=2)
        assert original.journal.retired[-1].kind=='tree_exited'
        assert original.counts==dict(files=0,memory=0)
    asyncio.run(run())


def test_network_policy_refuses_inherited_socket_before_birth(original):
    import socket
    left,right=socket.socketpair()
    try:
        with pytest.raises(ValueError,match='files and pipes'):
            original.control.spawn([sys.executable,'-c','pass'],
                cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,
                resource_fds=(left.fileno(),),network_policy='deny_external_v1')
        assert not original.journal.births
    finally:
        left.close();right.close()
        asyncio.run(original.control.close(None,shutdown_timeout_s=2))
    assert original.counts==dict(files=0,memory=0)


def test_real_chromium_exec_uses_original_isolation_and_retires_tree(original):
    script = """
import json,os
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
 browser=p.chromium.launch(channel='chromium',headless=True,timeout=8000,
   args=['--no-sandbox','--disable-dev-shm-usage'])
 page=browser.new_page()
 page.goto('data:text/html,<title>original-isolated-browser</title>',timeout=8000)
 print(json.dumps(dict(title=page.title(),namespace=os.readlink('/proc/self/ns/net'))),flush=True)
 browser.close()
"""
    # IPC intentionally discards stderr; preserve a failed browser's traceback
    # in the original bounded reply so EOF cannot hide the actual cause.
    from textwrap import indent
    script = ('import traceback,json\ntry:\n' + indent(script, ' ') +
              '\nexcept Exception:\n print(json.dumps({"error":traceback.format_exc()}),flush=True)\n raise\n')
    async def run():
        handle=await original.control.spawn_ipc([sys.executable,'-B','-c',script],
            cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=3,
            limit=8192,deadline=time.monotonic()+15,network_policy='deny_external_v1')
        try:
            reply=json.loads(await handle.stdout.readline(deadline=time.monotonic()+20))
            assert 'error' not in reply, reply.get('error')
            assert reply.get('title')=='original-isolated-browser', reply
            assert reply['namespace']=='net:['+handle.network_binding['isolation_id'][4:]+']'
        finally:
            await original.control.close(handle,shutdown_timeout_s=3)
        assert original.journal.retired[-1].kind=='tree_exited'
        assert original.counts==dict(files=0,memory=0)
    asyncio.run(run())


@pytest.mark.parametrize('wrong',[None,{'intent_id':'foreign'}])
def test_missing_original_typed_intent_prevents_network_birth(original,wrong):
    # Test-only09 boundary failure:08 must not invent the operation identity.
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    original.journal.child_process_intent=lambda **kwargs:wrong
    with pytest.raises(DataflowError):
        original.control.spawn([sys.executable,'-c','pass'],
            cwd=str(original.marker.parent),env=dict(os.environ),shutdown_timeout_s=2,
            network_policy='deny_external_v1')
    assert not original.journal.births
    asyncio.run(original.control.close(None,shutdown_timeout_s=2))
    assert original.counts==dict(files=0,memory=0)
