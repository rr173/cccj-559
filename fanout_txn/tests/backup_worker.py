"""Backup/restore worker used by the multi-process consistency test.

Modes (argv[1]):

  backup-full        take a full backup into ``$BK_BACKUP_DIR``
  backup-incremental take an incremental backup into ``$BK_BACKUP_DIR``
  writer             run cross-shard transactions for ``$BK_SECONDS``
  crash <phase>      crash a backup at a phase (see backup._CRASH_ENV)

The worker is started with ``python3 -I`` and adds the source trees to
``sys.path`` itself.
"""

import os
import sys
import time

sys.path.insert(0, os.environ['FANOUT_TXN_HOME'])
sys.path.insert(0, os.environ['DISKCACHE_HOME'])

import fanout_txn  # noqa: E402

CACHE_DIR = os.environ['BK_CACHE_DIR']
BACKUP_DIR = os.environ.get('BK_BACKUP_DIR')
SHARDS = int(os.environ.get('BK_SHARDS', '8'))

# Each logical slot is a pair of keys on different shards.  A transaction
# always writes both sides to the same generation token, so any snapshot that
# splits a transaction would expose a mismatched pair.
SLOTS = 4


def open_cache():
    return fanout_txn.TransactionalFanoutCache(CACHE_DIR, shards=SHARDS)


def mode_backup(kind):
    cache = open_cache()
    try:
        if kind == 'full':
            point = cache.backup_full(BACKUP_DIR)
        else:
            point = cache.backup_incremental(BACKUP_DIR)
        with open(os.path.join(BACKUP_DIR, 'last-point'), 'w',
                  encoding='utf-8') as writer:
            writer.write(point.id + '\n')
    finally:
        cache.close()


def mode_writer():
    cache = open_cache()
    deadline = time.monotonic() + float(os.environ['BK_SECONDS'])
    generation = 0
    try:
        while time.monotonic() < deadline:
            token = 'g%d-%d' % (os.getpid(), generation)
            with cache.transact() as txn:
                for slot in range(SLOTS):
                    txn.set('pair-left-%d' % slot, token)
                    txn.set('pair-right-%d' % slot, token)
                # Occasionally delete and recreate a key to exercise deletes;
                # both sides of a slot are always written or deleted together.
                if generation % 7 == 3:
                    txn.delete('pair-left-0')
                    txn.delete('pair-right-0')
            cache.set('counter-%d' % os.getpid(), generation)
            generation += 1
            time.sleep(0.001)
    finally:
        cache.close()


def mode_maintain():
    """Storage maintenance (culling) interleaved with every backup round."""
    cache = open_cache()
    deadline = time.monotonic() + float(os.environ['BK_SECONDS'])
    try:
        while time.monotonic() < deadline:
            cache.fanout.cull(retry=True)
            with cache.transact() as txn:
                txn.set('scratch', b'x' * 65536)
                txn.delete('scratch')
            time.sleep(0.005)
    finally:
        cache.close()


def mode_crash(phase):
    os.environ['FANOUT_TXN_BACKUP_CRASH'] = phase
    cache = open_cache()
    try:
        cache.backup_incremental(BACKUP_DIR)
    finally:
        cache.close()


def main():
    mode = sys.argv[1]
    if mode == 'backup-full':
        mode_backup('full')
    elif mode == 'backup-incremental':
        mode_backup('incremental')
    elif mode == 'writer':
        mode_writer()
    elif mode == 'maintain':
        mode_maintain()
    elif mode == 'crash':
        mode_crash(sys.argv[2])
    else:
        raise SystemExit('unknown mode %r' % (mode,))


if __name__ == '__main__':
    main()
