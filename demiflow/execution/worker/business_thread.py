"""The original work thread retains thread-affine source cleanup after business exit."""
from contextvars import copy_context
import threading
import time

from demiflow.execution.contracts.dataflow_errors import DataflowError


class WorkBusinessThread:
    """One business thread, followed by a single bounded cleanup slot.

    A timeout never clears an executing cleanup or retires its thread. The
    caller retries the same key and observes that original result; it cannot
    enqueue a second close while the first one still owns the source.
    """

    def __init__(self, run, *, failed, wake):
        self._run, self._failed, self._wake = run, failed, wake
        self._condition = threading.Condition()
        self.done = threading.Event()
        self._job = None
        self._stop = False
        self.thread = threading.Thread(target=copy_context().run, args=(self._serve,),
                                       name='dataflow-business', daemon=True)

    def start(self):
        self.thread.start()
        from demiflow.resources.capacity import track_owned_thread
        track_owned_thread(self.thread)

    def _serve(self):
        try:
            self._run()
        except BaseException as error:
            self._failed(error)
        finally:
            self._run = None
            self.done.set()
            self._wake()
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._stop or self._job is not None
                                         and not self._job['done'])
                if self._stop:
                    return
                job = self._job
            try:
                job['result'] = job['call']()
            except BaseException as error:
                job['error'] = error
            finally:
                with self._condition:
                    job['call'] = None
                    job['done'] = True
                    self._condition.notify_all()
                self._wake()

    def wait_done(self, *, deadline):
        if self.thread.ident is None:
            return
        if not self.done.wait(max(0, deadline - time.monotonic())):
            raise DataflowError('DEADLINE_EXCEEDED', 'Original work thread still owns startup or business')

    def _submit(self, key, call):
        if not self.done.is_set() or self._stop:
            raise DataflowError('CAPACITY_PENDING', 'Original business has not handed off source cleanup')
        if self._job is None:
            self._job = dict(key=key, call=call, done=False, result=None, error=None)
            self._condition.notify_all()
        elif self._job['key'] != key:
            raise DataflowError('CAPACITY_PENDING', 'Original thread still owns another cleanup result')
        return self._job

    def _take(self, job):
        self._job = None
        if job['error'] is not None:
            raise job['error']
        return job['result']

    def poll(self, key, call):
        """Schedule cleanup without blocking the instance's control pump."""
        with self._condition:
            job = self._submit(key, call)
            return (True, self._take(job)) if job['done'] else (False, None)

    def call(self, key, call, *, deadline):
        if threading.current_thread() is self.thread:
            return call()
        self.wait_done(deadline=deadline)
        with self._condition:
            job = self._submit(key, call)
            if not self._condition.wait_for(lambda: job['done'],
                    timeout=max(0, deadline - time.monotonic())):
                raise DataflowError('DEADLINE_EXCEEDED', 'Original source cleanup is still executing')
            return self._take(job)

    def drain_cleanup(self, *, deadline):
        """Consume a prior pause/close result before terminal cleanup proceeds."""
        self.wait_done(deadline=deadline)
        with self._condition:
            job = self._job
            if job is None:
                return
            if not self._condition.wait_for(lambda: job['done'],
                    timeout=max(0, deadline - time.monotonic())):
                raise DataflowError('DEADLINE_EXCEEDED', 'Original cleanup has not actually returned')
            self._take(job)

    def close(self, *, deadline):
        self.wait_done(deadline=deadline)
        with self._condition:
            if self._job is not None:
                raise DataflowError('CAPACITY_PENDING', 'Original source cleanup result is still owned')
            self._stop = True
            self._condition.notify_all()
        if self.thread.ident is not None:
            self.thread.join(max(0, deadline - time.monotonic()))
            if self.thread.is_alive():
                raise DataflowError('DEADLINE_EXCEEDED', 'Original source owner thread has not exited')
