"""Demonstration of the failure mode of plain diskcache.FanoutCache.

``FanoutCache.transact()`` enters every shard's SQLite transaction up front
and commits them independently when the ``with`` block exits (an ExitStack
closes the shard transactions in reverse order). Killing the process while
that shutdown sequence runs therefore reopens into a mixed state that
nothing repairs: some shards have committed, others never did.

This script is the "before" baseline for the recoverable wrapper: it uses
the same SIGKILL-between-shard-commits technique as the main test suite and
then shows that some keys of the transaction are visible while others are
not.

Shards are switched to rollback-journal mode (``DELETE``) so each COMMIT is
directly readable after reopening. With diskcache's default WAL mode the
long-lived shard connections pin the WAL read view and an unclean kill
loses the un-checkpointed frames -- an equally unrecoverable outcome, just
surfacing as "everything missing" instead of a partial view.
"""

import os
import signal
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
FANOUT_TXN_HOME = os.path.dirname(HERE)
DISKCACHE_HOME = os.path.dirname(FANOUT_TXN_HOME)
PYTHON = sys.executable

WORKER_SOURCE = """
import os, sys, time, contextlib as cl
sys.path.insert(0, %r)
import diskcache
from diskcache.core import Cache

cache = diskcache.FanoutCache(os.environ['PLAIN_CACHE_DIR'], shards=8,
                              sqlite_journal_mode='DELETE',
                              sqlite_synchronous=2)
status = os.environ['PLAIN_STATUS']
hold_after = int(os.environ['PLAIN_HOLD_AFTER'])
state = {'committed': 0}
original_public_transact = Cache.transact

@cl.contextmanager
def patched_transact(self, retry=False):
    # Wrapping the *public* transact() means the body of this wrapper runs
    # only after the inner _transact() generator has finished, i.e. after
    # this shard's durable COMMIT has executed and its rollback journal was
    # deleted.
    with original_public_transact(self, retry=retry) as payload:
        yield payload
    state['committed'] += 1
    with open(status, 'a') as fh:
        fh.write('committed:%%d\\n' %% state['committed'])
        fh.flush()
        os.fsync(fh.fileno())
    if state['committed'] == hold_after:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            time.sleep(0.05)

Cache.transact = patched_transact
with cache.transact():
    for key in ('tile-aaa', 'tile-bbb', 'tile-ccc', 'tile-ddd'):
        cache.set(key, 'committed-value')
cache.close()
""" % DISKCACHE_HOME


def main():
    workdir = tempfile.mkdtemp(prefix='plain-fanout-')
    cache_dir = os.path.join(workdir, 'cache')
    status = os.path.join(workdir, 'status.log')
    worker = os.path.join(workdir, 'worker.py')
    with open(worker, 'w', encoding='utf-8') as fh:
        fh.write(WORKER_SOURCE)

    env = dict(os.environ)
    env['PLAIN_CACHE_DIR'] = cache_dir
    env['PLAIN_STATUS'] = status
    # The four keys live on four different shards. Hold right after those
    # four shards have committed during context shutdown.
    env['PLAIN_HOLD_AFTER'] = '4'

    proc = subprocess.Popen(
        [PYTHON, '-I', worker], env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if os.path.exists(status) and 'committed:4' in open(
                status, encoding='utf-8').read():
            break
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError('worker exited early: %r' % err)
        time.sleep(0.01)
    proc.send_signal(signal.SIGKILL)
    proc.wait()

    sys.path.insert(0, DISKCACHE_HOME)
    import diskcache
    reopened = diskcache.FanoutCache(
        cache_dir, shards=8, sqlite_journal_mode='DELETE',
        sqlite_synchronous=2,
    )
    state = {key: reopened.get(key, default='<missing>')
             for key in ('tile-aaa', 'tile-bbb', 'tile-ccc', 'tile-ddd')}
    reopened.close()
    print('plain FanoutCache state after SIGKILL between shard commits:')
    for key, value in sorted(state.items()):
        print('  %-9s -> %s' % (key, value))
    visible = sorted(k for k, v in state.items() if v != '<missing>')
    missing = sorted(k for k, v in state.items() if v == '<missing>')
    if visible and missing:
        print('\nMIXED STATE: %s committed, %s lost, and nothing repairs it.'
              % (visible, missing))
        return 0
    print('did not reproduce mixed state (timing dependent)')
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
