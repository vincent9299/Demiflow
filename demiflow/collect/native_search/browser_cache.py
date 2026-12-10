"""Finite private HTTP cache for responses delivered through CDP fulfillment.

Chromium does not put fulfilled responses in its network cache. Retain only
explicitly fresh, complete responses in the renderer's declared memory window.
Unknown freshness or validation needs cause a real, separately admitted hop.
"""
from collections import OrderedDict
from email.utils import parsedate_to_datetime
import hashlib
import time


def _directives(value):
    result = {}
    for item in value.split(','):
        key, sep, val = item.partition('=')
        key = key.strip().lower()
        if key in result:
            return {'no-store': None}  # Ambiguous freshness never authorizes reuse.
        result[key] = val.strip().strip('"') if sep else None
    return result


class BrowserCache:
    def __init__(self, *, maximum, entries):
        self.maximum, self.entries = maximum, entries
        self.items, self.size = OrderedDict(), 0

    def clear(self):
        self.items.clear()
        self.size = 0

    def key(self, request):
        from demiflow.execution.contracts.recovery_contract import document
        headers = {k.lower(): v for k,v in request['headers'].items()}
        directives = _directives(headers.get('cache-control',''))
        if (request['method'] not in ('GET','HEAD') or request.get('body') is not None
                or {'no-cache','no-store','max-age','min-fresh'} & directives.keys()
                or headers.get('pragma','').lower() == 'no-cache' or 'range' in headers):
            self.clear()  # Conservative invalidation for unsafe/revalidated exchanges.
            return None
        # Exact request header identity is stricter than Vary. It also retains
        # origin, Cookie and declared Authorization partitions without sharing
        # a cached response with another credential or request context.
        return hashlib.sha256(document([request['method'],request['url'],sorted(headers.items())],
                                      self.maximum)).digest()

    def get(self, key):
        if key is None or key not in self.items:
            return None
        expires, value, size, stored = self.items[key]
        if time.monotonic() >= expires:
            self.size -= size
            del self.items[key]
            return None
        self.items.move_to_end(key)
        headers = [entry for entry in value['responseHeaders'] if entry['name'].lower() != 'age']
        old = next((entry['value'] for entry in value['responseHeaders'] if entry['name'].lower() == 'age'), '0')
        headers.append(dict(name='Age', value=str(max(0, int(old)) + int(time.monotonic()-stored))))
        return {**value, 'responseHeaders': headers}

    def requires_cached(self, request):
        headers = {k.lower():v for k,v in request['headers'].items()}
        return 'only-if-cached' in _directives(headers.get('cache-control',''))

    def put(self, key, value):
        if key is None or value['responseCode'] not in (200,203,204,300,301,308,404,405,410,414,501):
            return
        headers = {}
        for entry in value['responseHeaders']:
            name = entry['name'].lower()
            headers[name] = headers.get(name,'') + (',' if name in headers else '') + entry['value']
        directives = _directives(headers.get('cache-control',''))
        if ({'no-store','no-cache'} & directives.keys() or 'set-cookie' in headers
                or '*' in headers.get('vary','') or 'content-range' in headers):
            return
        try:
            now = time.time()
            date = parsedate_to_datetime(headers['date']).timestamp() if 'date' in headers else now
            age = int(headers.get('age','0'))
            if age < 0:
                return
            age = max(age, max(0, now-date))
            if 'max-age' in directives:
                lifetime = int(directives['max-age'])
            elif 'expires' in headers:
                lifetime = parsedate_to_datetime(headers['expires']).timestamp()-date
            else:
                return
            ttl = lifetime-age
            if not 0 < ttl < 2**63:
                return
        except (ValueError, TypeError, OverflowError):
            return
        import math
        value = {**value, 'responseHeaders': [entry for entry in value['responseHeaders']
            if entry['name'].lower() != 'age'] + [dict(name='Age',value=str(math.ceil(age)))]}
        from demiflow.execution.contracts.record_codec import json_copy_workspace
        size = json_copy_workspace(value) + 512
        if size > self.maximum:
            return
        prior = self.items.pop(key, None)
        if prior is not None:
            self.size -= prior[2]
        while self.items and (self.size+size > self.maximum or len(self.items) >= self.entries):
            _, (_, _, released, _) = self.items.popitem(last=False)
            self.size -= released
        self.items[key] = (time.monotonic()+ttl, value, size, time.monotonic())
        self.size += size
