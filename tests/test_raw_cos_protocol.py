"""Real HTTPS streaming with an independent COS signature verifier; no cloud I/O."""
from demiflow.execution.pipeline.local_kernel import local_execution as _local_execution
from contextlib import contextmanager
import datetime
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import ipaddress
from pathlib import Path
import ssl
import threading
from urllib.parse import parse_qs,urlsplit,quote

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes,serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from demiflow import data
from demiflow.collect import FetchPolicy,HttpSource,CosSource
from demiflow.objects import ObjectRef
from demiflow.secrets import Secret


@contextmanager
def cos_origin(tmp_path,*,wrong_version=False,expired=False,hostname=False):
    key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
    name=x509.Name([x509.NameAttribute(NameOID.COMMON_NAME,'cos-fixture')])
    now=datetime.datetime.now(datetime.timezone.utc)
    certificate=(x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now-datetime.timedelta(days=2))
        .not_valid_after(now-datetime.timedelta(days=1) if expired else now+datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName('localhost')] if hostname else [x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]),critical=False)
        .sign(key,hashes.SHA256()))
    cert=tmp_path/'ca.pem';private=tmp_path/'key.pem'
    cert.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    private.write_bytes(key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()))
    body=b'cos-fixture-raw-object';seen=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_GET(self):
            parsed=urlsplit(self.path);params={k:v[0] for k,v in parse_qs(parsed.query).items()}
            auth=dict(p.split('=',1) for p in self.headers.get('authorization','').split('&'))
            canonical='&'.join(k.lower()+'='+quote(str(v),safe='') for k,v in sorted(params.items()))
            http='get\n'+parsed.path+'\n'+canonical+'\nhost='+self.headers['Host']+'\n'
            sign_key=hmac.new(b'synthetic-cos-key',auth['q-key-time'].encode(),hashlib.sha1).hexdigest()
            string='sha1\n'+auth['q-sign-time']+'\n'+hashlib.sha1(http.encode()).hexdigest()+'\n'
            signature=hmac.new(sign_key.encode(),string.encode(),hashlib.sha1).hexdigest()
            valid=(auth['q-signature']==signature and auth['q-ak']=='synthetic-cos-id' and
                auth['q-url-param-list']==';'.join(k.lower() for k in sorted(params)) and
                self.headers.get('x-cos-security-token')=='synthetic-session-token')
            seen.append({'path':parsed.path,'params':params,'valid':valid,'if_match':self.headers.get('if-match')})
            code=403 if not valid or parsed.path=='/denied' else 404 if parsed.path=='/missing' else 200
            self.send_response(code);self.send_header('Content-Length',str(len(body) if code==200 else 0))
            self.send_header('x-cos-version-id','wrong' if wrong_version else params.get('versionId','current'))
            self.send_header('ETag','"version-etag"');self.end_headers()
            if code==200:self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);tls.load_cert_chain(cert,private)
    server.socket=tls.wrap_socket(server.socket,server_side=True)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield f'https://127.0.0.1:{server.server_port}',cert,body,seen
    finally:server.shutdown();server.server_close();thread.join()


def policy(endpoint,cert,monkeypatch):
    for name,value in [('ID','synthetic-cos-id'),('KEY','synthetic-cos-key'),('TOKEN','synthetic-session-token')]:
        monkeypatch.setenv('DEMIFLOW_COS_FIXTURE_'+name,value)
    return FetchPolicy(max_object_bytes=1024,http=HttpSource(allow_private=True,ca_file=str(cert)),
        cos=(CosSource(bucket='fixture-bucket',region='fixture-region',endpoint=endpoint,
            secret_id=Secret('DEMIFLOW_COS_FIXTURE_ID'),secret_key=Secret('DEMIFLOW_COS_FIXTURE_KEY'),
            session_token=Secret('DEMIFLOW_COS_FIXTURE_TOKEN')),))


def test_cos_version_path_signing_if_match_and_known_failures(tmp_path,monkeypatch):
    with cos_origin(tmp_path) as (endpoint,cert,body,seen):
        p=policy(endpoint,cert,monkeypatch)
        requests=[{'uri':'cos://fixture-bucket/中文%20file','source_version':{'kind':'cos_version_id','value':'v1+&two'}},
            {'uri':'cos://fixture-bucket/etag','source_version':{'kind':'http_etag','value':'"version-etag"'}},
            {'uri':'cos://fixture-bucket/missing'},{'uri':'cos://fixture-bucket/denied'}]
        rows=data.from_items([{'id':i,'request':r} for i,r in enumerate(requests)]).map_fetch(policy=p,concurrency=1).take_all(max_rows=1_000_000, max_bytes=1024**3)
        results={r['id']:r['result'] for r in rows}
        assert results[0]['status']=='ok' and ObjectRef(**results[0]['raw_ref']).read(max_bytes=1024)==body
        assert results[0]['source']['cos_version_id']=='v1+&two'
        assert results[1]['status']=='ok' and results[2]['reason']=='not_found' and results[3]['reason']=='access_denied'
        assert len(seen)==4 and all(r['valid'] for r in seen)
        assert any(r['if_match']=='"version-etag"' for r in seen)
        import json
        encoded=json.dumps(rows)
        for secret in ('synthetic-cos-id','synthetic-cos-key','synthetic-session-token'):assert secret not in encoded


@pytest.mark.parametrize('expired,hostname',[(True,False),(False,True)])
def test_remote_tls_rejection_is_a_terminal_result(tmp_path,monkeypatch,expired,hostname):
    with cos_origin(tmp_path,expired=expired,hostname=hostname) as (endpoint,cert,body,seen):
        rows=data.from_items([{'request':{'uri':'cos://fixture-bucket/item'}}]).map_fetch(
            concurrency=1,policy=policy(endpoint,cert,monkeypatch)).take_all(max_rows=1_000_000, max_bytes=1024**3)
        assert rows[0]['result']['reason']=='tls_peer_rejected' and rows[0]['result']['status']=='error'
        assert not seen


def test_cos_version_mismatch_never_falls_back_to_current(tmp_path,monkeypatch):
    with cos_origin(tmp_path,wrong_version=True) as (endpoint,cert,body,seen):
        row=data.from_items([{'request':{'uri':'cos://fixture-bucket/item','source_version':{'kind':'cos_version_id','value':'fixed'}}}]).map_fetch(
            concurrency=1,policy=policy(endpoint,cert,monkeypatch)).take(1)[0]
        assert row['result']['reason']=='source_version_mismatch' and len(seen)==1


def test_tls_failed_connection_close_does_not_close_another_live_request(tmp_path,monkeypatch):
    from demiflow.execution.pipeline.run_context import RunContext
    from test_map_fetch_request_shares import _origin
    from httpcore._backends.anyio import AnyIOStream
    closed=threading.Event();calls=[]
    original_close=AnyIOStream.aclose
    def respond(handler):
        calls.append(handler.path)
        assert closed.wait(10)
        handler.send_response(200);handler.send_header('Content-Length','2');handler.end_headers()
        handler.wfile.write(b'ok')
    with cos_origin(tmp_path,expired=True) as (endpoint,cert,_,seen),_origin(respond) as url:
        tls_port=urlsplit(endpoint).port
        async def observe(stream):
            sock=stream.get_extra_info('socket')
            try:port=sock.getpeername()[1] if sock is not None else None
            except OSError:port=None
            await original_close(stream)
            if port==tls_port:closed.set()
        monkeypatch.setattr(AnyIOStream,'aclose',observe)
        with RunContext.start(tmp_path/'run') as run,_local_execution(workers=1,partitions=1,worker_mode='thread'):
            rows=data.from_items([{'request':{'uri':uri}} for uri in (url+'/body','cos://fixture-bucket/item')]).map_fetch(
                policy=policy(endpoint,cert,monkeypatch),concurrency=2).take_all(max_rows=2,max_bytes=65536)
            by_uri={row['request']['uri']:row['result'] for row in rows}
            assert by_uri[url+'/body']['status']=='ok'
            assert ObjectRef(**by_uri[url+'/body']['raw_ref']).read(max_bytes=2)==b'ok'
            assert by_uri['cos://fixture-bucket/item']['reason']=='tls_peer_rejected'
            with run.journal._connection() as db:
                assert db.execute('SELECT sum(requests),sum(used),sum(finalized) FROM runtime_raw_attempts').fetchone()==(2,2,2)
        assert calls==['/body'] and not seen and closed.is_set()


def test_tls_close_without_confirmation_keeps_original_unknown_attempt(tmp_path,monkeypatch):
    from httpcore._backends.anyio import AnyIOStream
    from demiflow.execution.pipeline.run_context import RunContext
    from demiflow.execution.contracts.dataflow_errors import DataflowError
    original_close=AnyIOStream.aclose
    closes={}
    async def lose_confirmation(stream):
        count=closes[id(stream)]=closes.get(id(stream),0)+1
        await original_close(stream)
        if count==2:raise RuntimeError('TLS close proof lost')
    with cos_origin(tmp_path,expired=True) as (endpoint,cert,_,seen):
        monkeypatch.setattr(AnyIOStream,'aclose',lose_confirmation)
        with pytest.raises(DataflowError,match='no confirmed transport drain'):
            with RunContext.start(tmp_path/'run') as run,_local_execution(workers=1,partitions=1,worker_mode='thread'):
                try:
                    data.from_items([{'request':{'uri':'cos://fixture-bucket/item'}}]).map_fetch(
                        concurrency=1,policy=policy(endpoint,cert,monkeypatch)).take_all(max_rows=1,max_bytes=65536)
                finally:
                    with run.journal._connection() as db:
                        assert db.execute('SELECT requests,finalized FROM runtime_raw_attempts').fetchone()==(1,0)
        assert not seen and 2 in closes.values()
