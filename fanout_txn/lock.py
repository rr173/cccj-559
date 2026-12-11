"""Cross-process lock used to serialize transactions and recovery.

diskcache itself only relies on each shard SQLite database's own write lock
(``BEGIN IMMEDIATE``); there is no lock that covers more than one shard. The
transaction protocol therefore needs its own global lock that:

* is shared between different processes (cooperating or unrelated), and is
  released automatically by the kernel if a process is killed with SIGKILL;
* is reentrant inside one process so that nested ``transact()`` blocks and
  single-key writes issued from inside a transaction do not self-deadlock;
* is safe to use from multiple threads of one process.

The implementation combines an advisory POSIX file lock (``fcntl.flock``)
for the cross-process guarantee with a per-process :class:`threading.RLock`
for thread safety. Only the owning thread may unlock.
"""

import errno
import fcntl
import os
import threading
import time


class LockTimeout(TimeoutError):
    """Raised when the global write lock cannot be acquired in time."""


class ProcessLock:
    """A reentrant, cross-process advisory lock backed by a lock file."""

    def __init__(self, path, timeout=60.0, poll_interval=0.05):
        """
        :param str path: lock file path; the parent directory must exist
        :param float timeout: default maximum seconds to wait for the lock
        :param float poll_interval: seconds between acquisition attempts
        """
        self._path = path
        self._timeout = timeout
        self._poll_interval = poll_interval
        self._rlock = threading.RLock()
        self._depth = 0
        self._owner = None
        self._fh = None

    @property
    def path(self):
        """Path of the underlying lock file."""
        return self._path

    def acquire(self, timeout=None):
        """Acquire the lock, blocking until available or until timeout.

        Reentrant for the owning thread. Returns True on success and raises
        :class:`LockTimeout` if the lock could not be acquired.
        """
        if timeout is None:
            timeout = self._timeout
        # RLock serializes threads within this process and provides
        # reentrancy for nested acquisitions by the same thread.
        self._rlock.acquire()
        tid = threading.get_ident()
        if self._depth > 0 and self._owner == tid:
            self._depth += 1
            return True
        try:
            fh = open(self._path, 'a+b')
            try:
                fh.seek(0)
                fh.write(('%d\n' % os.getpid()).encode('ascii'))
                fh.flush()
            except OSError:
                # A broken write must not stop us from taking the lock.
                pass
            deadline = None if timeout is None else time.monotonic() + timeout
            while True:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN):
                        fh.close()
                        raise
                    if deadline is not None and time.monotonic() >= deadline:
                        fh.close()
                        raise LockTimeout(
                            'timed out waiting for write lock %s' % self._path
                        ) from None
                    time.sleep(self._poll_interval)
            self._fh = fh
            self._owner = tid
            self._depth = 1
            return True
        except BaseException:
            self._rlock.release()
            raise

    def release(self):
        """Release one level of the lock; only the owning thread may call."""
        tid = threading.get_ident()
        if self._owner != tid or self._depth == 0:
            raise RuntimeError('release() called by a thread that does not '
                               'hold the lock')
        self._depth -= 1
        if self._depth == 0:
            fh = self._fh
            self._fh = None
            self._owner = None
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            finally:
                fh.close()
        self._rlock.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False

    def close(self):
        """Release OS resources if the lock is not held."""
        with self._rlock:
            if self._depth != 0:
                raise RuntimeError('cannot close a lock that is still held')
            if self._fh is not None:
                self._fh.close()
                self._fh = None

    def __repr__(self):
        return 'ProcessLock(path=%r, depth=%d)' % (self._path, self._depth)
