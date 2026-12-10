"""One real HTTP hop in the original sender, returned to a paused renderer.

The browser owns cookies, redirect/method policy and rendering. This adapter
owns neither a second quota pool nor an HTTP retry/redirect loop.
"""
import base64
from .browser import BrowserFailure


def exchange(request, *, config):
    from .worker_network import request as send_http
    from demiflow.execution.contracts.recovery_contract import document
    maximum = request['max_bytes']
    if type(maximum) is not int or not 0 < maximum <= config['max_bytes']:
        raise BrowserFailure('response_too_large', 'Browser response has no original byte window')
    # Bound request material before decoding its binary body. The same finite
    # per-worker reservation covers response, base64 and both guarded pipes.
    document(request, config['max_bytes'])
    body = request.get('body')
    if body is not None:
        body = base64.b64decode(body, validate=True)
    response = send_http(request['method'], request['url'], headers=request['headers'],
        **({'data': body} if body is not None else {}), response_bytes=maximum,
        allow_redirects=False, raise_for_httperror=False)
    # curl delivers decoded body bytes. Replaying the compressed or chunked
    # transfer headers would corrupt the fulfilled response. Preserve duplicate
    # Set-Cookie and all other end-to-end headers, including redirect Location.
    headers = [{'name': key, 'value': value} for key, value in response.headers.multi_items()
               if key.lower() not in {'transfer-encoding', 'content-encoding', 'content-length',
                                      'connection', 'keep-alive', 'proxy-authenticate', 'upgrade'}]
    if request['method'] == 'HEAD' or response.status_code == 304:
        if 'content-length' in response.headers:
            headers.append({'name':'Content-Length','value':response.headers['content-length']})
    else:
        headers.append({'name':'Content-Length','value':str(len(response.content))})
    document(headers, config['max_bytes'])
    return dict(responseCode=response.status_code, responseHeaders=headers,
                body=base64.b64encode(response.content).decode('ascii'), bytes=len(response.content))


class BrowserClient:
    """The original sender services one isolated renderer through its owner."""
    def __init__(self, config, send, receive):
        self.config, self.send, self.receive = config, send, receive

    def fetch(self, url, **options):
        self.send(dict(event='browser_fetch', url=url, options=options))
        sequence = 0
        while True:
            message = self.receive()
            if message.get('event') == 'browser_result':
                if message.get('error') is not None:
                    error = message['error']
                    raise BrowserFailure(error['status'], error['reason'], error.get('metrics'))
                return message['value']
            if message.get('event') != 'browser_http' or message.get('sequence') != sequence + 1:
                raise RuntimeError('Browser response has no original request')
            sequence += 1
            # Failures retain their original classification. The parent checks
            # actual HTTP retirement before forwarding any error to Chromium.
            try:
                value = exchange(message['request'], config=self.config)
            except Exception as error:
                from .errors import classify
                reply = dict(error=dict(status=classify(error), reason=type(error).__name__))
            else:
                reply = dict(value=value)
            # The parent accepts this reply only after the original http_close
            # has drained. Unknown transport close still forces both trees out.
            self.send(dict(event='browser_http_result', sequence=sequence, **reply))

    def close(self):
        # Physical exit belongs to the parent's two original process owners.
        pass
