"""Private renderer entry point, launched only by the original isolated owner."""
from .worker import receive, send
from .browser import BrowserTransport, BrowserFailure


def main():
    import os
    from . import worker
    config = receive()
    worker._IPC_LIMIT = config['execution_ipc_limit']
    if not config.get('isolated_browser') or not config.get('execution_session'):
        raise RuntimeError('Renderer requires its original isolated process binding')
    browser = BrowserTransport(config, send, receive)
    try:
        send(dict(event='ready', session=config['execution_session'], pid=os.getpid()))
        while True:
            command = receive()
            if command.get('op') != 'browser_fetch':
                raise RuntimeError('Invalid isolated renderer operation')
            if command.get('reset_cache'):
                browser.cache.clear()
            try:
                value = browser.fetch(command['url'], **command['options'])
                send(dict(event='browser_result', value=value))
            except BrowserFailure as error:
                send(dict(event='browser_result', error=dict(status=error.status,
                    reason=error.reason, metrics=error.metrics)))
    finally:
        browser.close()


if __name__ == '__main__':
    try:
        main()
    except EOFError:
        pass
    except BaseException as error:
        try:
            send(dict(event='fatal', reason=type(error).__name__))
        except (BrokenPipeError, OSError):
            pass
