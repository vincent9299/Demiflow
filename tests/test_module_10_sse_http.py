"""Original real SSE socket fixture, independent of retired execution helpers."""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pytest

def event(value):
    return ('data: ' + (value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)) + '\r\n\r\n').encode()


def chunk(content='', finish=None):
    return {'id':'fixture', 'model':'mock-model', 'choices':[{'index':0, 'delta':{'content':content}, 'finish_reason':finish}]}


def wire(answer='中文', *, done=True, finish='stop'):
    return (b'\xef\xbb\xbf: heartbeat\r\n\r\n' + event(chunk('{"result":'))
        + event(chunk(json.dumps(answer, ensure_ascii=False)+'}', finish))
        + event({'choices':[], 'usage':{'prompt_tokens':11,'completion_tokens':7}})
        + (event('[DONE]') if done else b''))


@pytest.fixture
def sse_server(monkeypatch):
    state={'requests':[], 'ports':[], 'active':0, 'peak':0, 'delay':.005, 'done':True, 'hold':False}
    lock=threading.Lock()
    class Handler(BaseHTTPRequestHandler):
        protocol_version='HTTP/1.1'
        def do_POST(self):
            body=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            answer=body['messages'][-1]['content']
            with lock:
                index=len(state['requests'])
                state['requests'].append(body);state['ports'].append(self.client_address[1]);state['active']+=1
                state['peak']=max(state['peak'],state['active'])
            try:
                raw=(state['respond'](body,index) if 'respond' in state
                     else wire(answer,done=state['done']))
                self.send_response(200);self.send_header('Content-Type','text/event-stream')
                self.send_header('Content-Length',str(len(raw)));self.end_headers()
                for offset in range(0,len(raw),47):
                    self.wfile.write(raw[offset:offset+47]);self.wfile.flush()
                    time.sleep(.5 if state['hold'] else state['delay'])
            except (BrokenPipeError,ConnectionResetError):pass
            finally:
                with lock:state['active']-=1
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    monkeypatch.setenv('TEST_PROMPT_URL', f'http://127.0.0.1:{server.server_port}/v1')
    monkeypatch.setenv('TEST_PROMPT_KEY','fixture')
    yield state
    server.shutdown();server.server_close();thread.join()


