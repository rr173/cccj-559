"""Worker process used by the crash/recovery tests.

It runs one cross-shard transaction against an existing cache directory and
announces durable checkpoints by appending lines to a status file. The test
driver watches that file and sends SIGKILL at the requested checkpoint, so
the kill really happens *between* shard commits (rather than at a point the
worker itself chose).

Modes (argv[1]):

  baseline      write pre-transaction baseline keys and exit
  txn           run the cross-shard transaction; crash point from argv[2]
                (``none`` / ``journal_pending`` / ``shard_0`` / ``shard_1``)
  concurrent    run an independent transaction (the "other" transaction)
  fail_body     raise inside the ``with`` block (ordinary failure path)

The worker deliberately uses only stdlib + diskcache + fanout_txn and is
safe to run under ``python3 -I`` when both packages are importable via the
paths printed by the test driver (it inserts them into sys.path itself).
"""

import os
import sys
import time

# Make fanout_txn importable when run with -I.
sys.path.insert(0, os.environ['FANOUT_TXN_HOME'])
sys.path.insert(0, os.environ['DISKCACHE_HOME'])

import fanout_txn  # noqa: E402

CACHE_DIR = os.environ['TXN_CACHE_DIR']
STATUS_FILE = os.environ.get('TXN_STATUS_FILE')
SHARDS = int(os.environ.get('TXN_SHARDS', '8'))

# Deterministic, distinct keys. The driver asserts they land on >=2 shards.
TXN_KEYS = ['tile-aaa', 'tile-bbb', 'tile-ccc', 'tile-ddd']
TXN_VALUE = 'committed-value'
BASELINE = {'base-1': 'base-value-1', 'base-2': 'base-value-2'}
OTHER_KEY = 'other-txn-key'
OTHER_VALUE = 'other-txn-value'


def checkpoint(name):
    """Announce a durable checkpoint; optionally self-kill for quick tests.

    When ``TXN_HOLD_AT`` matches the checkpoint, the worker also sleeps,
    giving the external test driver a wide window to deliver a real SIGKILL
    at exactly this point (the commit is blocked while we sleep).
    """
    if STATUS_FILE:
        with open(STATUS_FILE, 'a', encoding='utf-8') as fh:
            fh.write(name + '\n')
            fh.flush()
            os.fsync(fh.fileno())
    crash_point = os.environ.get('TXN_SELF_CRASH')
    if crash_point and crash_point == name:
        # os._exit bypasses all cleanup, like SIGKILL with respect to
        # SQLite/journal durability (no atexit, no exception handling).
        os._exit(137)
    hold_at = os.environ.get('TXN_HOLD_AT')
    if hold_at and hold_at == name:
        deadline = time.monotonic() + float(
            os.environ.get('TXN_HOLD_SECONDS', '15')
        )
        while time.monotonic() < deadline:
            time.sleep(0.05)


def open_cache():
    return fanout_txn.TransactionalFanoutCache(CACHE_DIR, shards=SHARDS)


def mode_baseline():
    cache = open_cache()
    try:
        for key, value in BASELINE.items():
            cache.set(key, value)
    finally:
        cache.close()


def mode_txn():
    cache = open_cache()
    # Crash hooks give deterministic internal crash points; the external
    # SIGKILL driver uses the checkpoint lines instead.
    cache.crash_hooks['journal_pending'] = lambda: checkpoint('journal_pending')
    cache.crash_hooks['journal_committed'] = \
        lambda: checkpoint('journal_committed')

    def shard_hook(shard_index, ordinal, total):
        checkpoint('shard_committed:%d:%d:%d' % (shard_index, ordinal, total))

    cache.crash_hooks['shard_committed'] = shard_hook
    try:
        with cache.transact() as txn:
            for key in TXN_KEYS:
                txn.set(key, TXN_VALUE, tag='batch-42')
            # Also exercise a delete inside the same transaction.
            txn.delete('base-2')
        checkpoint('complete')
    finally:
        cache.close()


def mode_concurrent():
    cache = open_cache()
    try:
        cache.set(OTHER_KEY, OTHER_VALUE, tag='other')
        checkpoint('other_committed')
    finally:
        cache.close()


def mode_fail_body():
    cache = open_cache()
    try:
        try:
            with cache.transact() as txn:
                txn.set('should-never-exist', 'x')
                raise RuntimeError('boom: caller failure')
        except RuntimeError:
            pass
        checkpoint('body_failed')
    finally:
        cache.close()


def main():
    mode = sys.argv[1]
    if mode == 'baseline':
        mode_baseline()
    elif mode == 'txn':
        mode_txn()
    elif mode == 'concurrent':
        mode_concurrent()
    elif mode == 'fail_body':
        mode_fail_body()
    else:
        raise SystemExit('unknown mode %r' % mode)


if __name__ == '__main__':
    main()
