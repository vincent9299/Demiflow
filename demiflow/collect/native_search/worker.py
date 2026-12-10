"""Private pipe worker that runs search source adapters for one native session."""
from __future__ import annotations

import datetime
import json
import logging
from pathlib import Path
import sys
import warnings
import threading

_CHILD_REQUESTS = None
_SEND_LOCK = threading.Lock()
_IPC_LIMIT = None

# stdout is protocol only, including while untrusted third-party code prints.
WIRE = sys.stdout
sys.stdout = sys.stderr
logging.disable(logging.CRITICAL)
warnings.filterwarnings('ignore')

ONLINE_DEFAULTS = {'method': 'GET', 'headers': {}, 'data': {}, 'json': {}, 'content': b'', 'url': '',
                   'cookies': {}, 'allow_redirects': False, 'max_redirects': 0, 'soft_max_redirects': 0,
                   'auth': None, 'verify': None, 'raise_for_httperror': True}
# Older receipts carry result classes of the previously vendored search engine.
LEGACY_RESULT_MODULES = ('searx.result_types',)


def send(value):
    raw = json.dumps(value, ensure_ascii=False, separators=(',', ':')) + '\n'
    if _IPC_LIMIT is not None and len(raw.encode()) > _IPC_LIMIT:
        raise ValueError('Search IPC frame exceeds original bound')
    with _SEND_LOCK:
        WIRE.write(raw)
        WIRE.flush()


def receive():
    return _raw_receive() if _CHILD_REQUESTS is None else _CHILD_REQUESTS.receive()


def _raw_receive():
    line = sys.stdin.readline(-1 if _IPC_LIMIT is None else _IPC_LIMIT + 1)
    if not line:
        raise EOFError()
    if _IPC_LIMIT is not None and (len(line.encode()) > _IPC_LIMIT or not line.endswith("\n")):
        raise ValueError("Search IPC frame exceeds original bound")
    return json.loads(line)


def encode(value):
    # Preserve dates, sets and nested mappings across private IPC.
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return {'__native_type__': 'datetime:' + type(value).__name__, 'value': value.isoformat()}
    if isinstance(value, datetime.timedelta):
        return {'__native_type__': 'datetime:timedelta', 'value': value.total_seconds()}
    if isinstance(value, (set, frozenset)):
        return {'__native_type__': 'set', 'value': [encode(v) for v in value]}
    if isinstance(value, dict):
        return {'__native_type__': 'mapping', 'value': [[encode(k), encode(v)] for k, v in value.items()]}
    if isinstance(value, (list, tuple)):
        return [encode(v) for v in value]
    return value


def decode(value):
    if isinstance(value, list):
        return [decode(v) for v in value]
    if not isinstance(value, dict):
        return value
    if '__native_type__' not in value:
        return {k: decode(v) for k, v in value.items()}
    name, body = value['__native_type__'], value['value']
    if name == 'mapping':
        return {decode(k): decode(v) for k, v in body}
    if name == 'set':
        return set(decode(body))
    if name == 'datetime:timedelta':
        return datetime.timedelta(seconds=body)
    if name in ('datetime:date', 'datetime:datetime', 'datetime:time'):
        return getattr(datetime, name.split(':')[1]).fromisoformat(body)
    module, _, cls = name.partition(':')
    if not module.startswith(LEGACY_RESULT_MODULES) or not cls or cls.startswith('_'):
        raise ValueError('Unsupported result class')
    fields = decode(body)
    if not isinstance(fields, dict):
        raise ValueError('Invalid result record')
    fields.pop('parsed_url', None)
    from .results import TYPED
    fields[TYPED] = cls
    return fields


def pack(result):
    return encode(result)


def unpack(result):
    decoded = decode(result)
    if isinstance(decoded, dict):
        decoded.pop('parsed_url', None)
    return decoded


def bootstrap(config):
    """Load every source and its network; a source that cannot be used gets a receipt status in ``errors``."""
    from . import worker_network
    from .sources import SourceLoadError, load
    loaded, errors = {}, {}
    for settings in config['sources']:
        name = settings['name'].lower()
        try:
            # Sources with an explicit backend search through google_search, with their adapter's network.
            loaded[name] = load(settings, config['timeout_s'])
        except SourceLoadError as exc:
            errors[name] = exc.status
        except (ImportError, SystemExit):
            errors[name] = 'dependency_error'
        except Exception:
            errors[name] = 'configuration_error'
    worker_network.install(config, send, receive, source_networks(config, loaded, errors))
    return loaded, errors


def source_networks(config, loaded, errors):
    """The network of every loaded source; a source whose network cannot be built gets a status in ``errors``.

    A source has a network of its own, built from its ``network`` mapping or else from its transport
    options. When ``network`` is a name, the source sends through that network instead and its own transport
    options are not consulted. A name is, in this order: a declared source (both then share options, rotation
    and clients); a catalog source or catalog network that is not declared (its default settings apply, it is
    not selected for search); ``ipv4`` or ``ipv6`` (bound to that address family); a session-wide network
    from ``outgoing['networks']``.
    """
    from . import worker_network
    from .catalog import NETWORKS, entries
    from .sources import transport_defaults
    outgoing = config['outgoing']
    declared = {settings['name'].lower() for settings in config['sources']}
    defaults = {**NETWORKS, **entries()}
    session = {'ipv4': {'local_addresses': '0.0.0.0'}, 'ipv6': {'local_addresses': '::'}}
    if isinstance(outgoing.get('networks'), dict):
        session.update(outgoing['networks'])
    named = {}

    def build(options, attributes=None):
        return worker_network.Network(worker_network.network_options(outgoing, options, attributes))

    def of(attributes, path):
        options = attributes.get('network')
        return by_name(options, path) if isinstance(options, str) else build(options, attributes)

    def by_name(name, path):
        if name in path:
            raise ValueError('Search networks name each other: ' + name)
        if name not in named:
            if name in declared:
                named[name] = of(vars(loaded[name]), path + (name,))  # a source that failed to load has none
            elif name in defaults:
                named[name] = of(transport_defaults({**defaults[name], 'name': name}), path + (name,))
            elif name in session:
                named[name] = build(session[name])
            else:
                raise ValueError('Unknown search network: ' + name)
        return named[name]

    networks = {}
    for name in list(loaded):
        try:
            networks[name] = by_name(name, ())
        except (Exception, SystemExit):
            errors[name] = 'configuration_error'
            del loaded[name]
    return networks


def accept_language(locale):
    if locale and locale != 'all':
        try:
            import babel
            parsed = babel.Locale.parse(locale, sep='-')
        except Exception:
            parsed = None
        if parsed is not None:
            territory = parsed.territory or parsed.language
            return f'{parsed.language},{parsed.language}-{territory};q=0.7,en;q=0.3'
    return 'en-US,en;q=0.9'


def request_params(engine, query, spec):
    """Search parameters for one source, or None when it cannot serve this request."""
    pageno, time_range = spec['pageno'], spec['time_range']
    if pageno > 1 and not engine.paging:
        return None
    if engine.max_page and engine.max_page < pageno:
        return None
    if time_range and not engine.time_range_support:
        return None
    return {'query': query, 'category': engine.categories[0] if engine.categories else '',
            'pageno': pageno, 'safesearch': spec['safesearch'], 'time_range': time_range,
            'engine_data': (spec.get('engine_data') or {}).get(engine.name, {}),
            'locale': spec['language'], 'language': engine.language or spec['language']}


def online_params(engine, query, params):
    """HTTP request parameters after the adapter's ``request``; ``url`` is empty when it declined."""
    params = {**{k: (v.copy() if isinstance(v, dict) else v) for k, v in ONLINE_DEFAULTS.items()}, **params}
    if engine.send_accept_language_header:
        params['headers']['Accept-Language'] = accept_language(params['locale'])
    engine.request(query, params)
    return params


def online_search(engine, query, params):
    from . import worker_network
    params = online_params(engine, query, params)
    if not params['url']:
        return None
    options = {'headers': params['headers'], 'cookies': params['cookies'], 'auth': params['auth'],
               'allow_redirects': params['allow_redirects'], 'raise_for_httperror': params['raise_for_httperror']}
    for key in ('curl_options', 'impersonate'):
        if params.get(key):
            options[key] = params[key]
    if params.get('verify') is not None:
        options['verify'] = params['verify']
    if params.get('max_redirects'):
        options['max_redirects'] = params['max_redirects']
    # A request is a GET or, for any other declared method, a POST with its body.
    method = 'GET' if params['method'] == 'GET' else 'POST'
    if method == 'POST':
        for key in ('data', 'json', 'content'):
            if params.get(key):
                options[key] = params[key]
    response = worker_network.request(method, params['url'], **options)
    response.search_params = params
    return engine.response(response)


def within_budget(results, limit):
    """The results as a list of packed records, read only as far as the session allows.

    Records are taken one at a time and counted: the first one past ``limit`` records, or past the bytes
    one reply may have (``worker_network.output_limit``, counted on the packed and encoded records), ends
    the search as response_too_large. A source that produces its results one by one (the SQLite source
    reading rows) is asked for nothing beyond that.

    However this ends, what the adapter returned is closed, once: the object itself when it has ``close``, and
    the iterator made from it when that is another object with a ``close`` (first the iterator).
    """
    from . import worker_network
    limit = min(limit, sys.maxsize)  # a count no list could reach is no limit
    room, packed, records = worker_network.output_limit(), [], None
    try:
        records = iter(results)
        for record in records:
            if len(packed) >= limit:
                raise worker_network.ResponseTooLarge()
            item = pack(record)
            room -= len(json.dumps(item, ensure_ascii=False).encode())
            if room < 0:
                raise worker_network.ResponseTooLarge()
            packed.append(item)
    finally:
        try:
            close = None if records is results else getattr(records, 'close', None)
            if close is not None:
                close()
        finally:
            close = getattr(results, 'close', None)
            if close is not None:
                close()
    return packed


def run_search(message, loaded, errors, initialized, config):
    from . import results as merging, worker_network
    from .errors import classify
    from .sources import capabilities
    name = message['engine']
    if name in errors:
        return {'status': errors[name], 'reason': errors[name], 'results': []}
    spec = message['parameters']
    worker_network.begin(name, config['timeout_s'])
    source = next(c for c in config['sources'] if c['name'].lower() == name)
    stage = 'initialize'
    try:
        if source.get('backend') in ('http', 'browser'):
            from .google_search import run
            value = run(message['query'], spec, source, config, send, receive)
            value['results'] = [pack(r) for r in value['results']]
            return value
        engine = loaded[name]
        if name not in initialized:
            init = getattr(engine, 'init', None)
            if init and init(source) is False:
                raise ValueError('Engine initialization declined')
            initialized.add(name)
        stage = 'search'
        capability = merging.plain(capabilities(engine))
        params = request_params(engine, message['query'], spec)
        if params is None:
            return {'status': 'unsupported_parameters', 'reason': 'Source does not support this query/page/time range',
                    'capabilities': capability, 'results': [], 'http': list(worker_network.http_receipts)}
        if getattr(engine, 'requires_language', False) and spec['language'] == 'all':
            adapter = Path(getattr(engine, '__file__', None) or name).stem
            return {'status': 'unsupported_parameters', 'reason': adapter + ' requires an explicit language', 'results': []}
        if engine.engine_type == 'offline':
            results = engine.search(message['query'], params)
        else:
            results = online_search(engine, message['query'], params)
        if results is None:
            return {'status': 'unsupported_parameters', 'reason': 'Adapter declined the request', 'results': []}
        encoded = within_budget(results, config['max_results'])
        # Validate with the merge rules before persisting a success.
        merging.validate(name, [unpack(r) for r in encoded])
        ignored = []
        if spec['safesearch'] and not engine.safesearch:
            ignored.append('safesearch')
        if spec['language'] != 'all' and not engine.language_support:
            ignored.append('language')
        return {'status': 'ok' if encoded else 'no_results', 'reason': '', 'results': encoded,
                'ignored_parameters': ignored,
                'capabilities': capability, 'http': list(worker_network.http_receipts)}
    except Exception as exc:
        status = classify(exc)
        if stage == 'initialize' and status == 'parse_error':
            status = 'initialization_error'
        return {'status': status, 'reason': type(exc).__name__, 'results': [],
                **({'backend': source['backend']} if source.get('backend') else {}),
                'http': list(worker_network.http_receipts)}


def merge(message):
    from . import results as merging
    groups = [{'engine': g['engine'], 'results': [unpack(r) for r in g['results']]} for g in message['groups']]
    return merging.merge(message['sources'], groups)


def inspect(loaded, errors):
    from . import results as merging
    keys = ('engine_type', 'paging', 'max_page', 'safesearch', 'language_support', 'time_range_support', 'about')
    return {'sources': {n: {k: merging.plain(getattr(e, k, None)) for k in keys} for n, e in loaded.items()},
            'errors': errors}


def main():
    from . import worker_network
    global _IPC_LIMIT
    config = receive()
    _IPC_LIMIT = config.get('execution_ipc_limit')
    loaded, errors = bootstrap(config)
    initialized = set()
    ready = {'event': 'ready'}
    if config.get('execution_session') is not None:
        import os
        ready.update(session=config['execution_session'], pid=os.getpid())
    send(ready)
    def execute(message):
        if message['op'] == 'search':
            result = run_search(message, loaded, errors, initialized, config)
        elif message['op'] == 'merge':
            result = merge(message)
        elif message['op'] == 'inspect':
            result = inspect(loaded, errors)
        else:
            raise ValueError('Unknown worker operation')
        encoded = json.dumps(result, ensure_ascii=False)
        if len(encoded.encode()) > worker_network.output_limit():
            result = {'status': 'response_too_large', 'reason': 'Worker output limit', 'results': []}
        send({'event': 'result', 'value': result})

    if config.get('execution_sender') is None:
        while True:
            execute(receive())
    else:
        import asyncio
        from .worker_requests import ChildRequests
        async def serve():
            global _CHILD_REQUESTS
            _CHILD_REQUESTS = child = ChildRequests(config['execution_sender'], send, _raw_receive)
            worker_network.bind_child_requests(child)
            pump = asyncio.create_task(child.pump())
            try:
                while True:
                    message = await child.commands.get()
                    if isinstance(message, BaseException):
                        raise message
                    await asyncio.to_thread(execute, message)
            finally:
                # EOF ends the sole reader. Physical cancellation/parent loss
                # remains the original guardian's whole-tree responsibility.
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)
        asyncio.run(serve())


if __name__ == '__main__':
    try:
        main()
    except EOFError:
        pass
    except BaseException as exc:
        # Exception strings and adapter logs may contain authentication URLs.
        try:
            send({'event': 'fatal', 'reason': type(exc).__name__})
        except (BrokenPipeError, OSError):
            pass
    finally:
        # Parent pipe closure must also stop a browser started by this worker.
        google = sys.modules.get('demiflow.collect.native_search.google_search')
        browser = getattr(google, '_browser', None)
        if browser is not None:
            try:
                browser.close()
            except Exception:
                pass
