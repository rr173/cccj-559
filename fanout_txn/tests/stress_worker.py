"""Multi-process concurrency worker for the transaction stress test.

Each process runs a sequence of cross-shard transactions. Every transaction
writes a unique generation token under two keys routed to different shards,
so the driver can afterwards assert the cache never mixes two generations of
the same logical pair.
"""

import os
import sys
import time

sys.path.insert(0, os.environ['FANOUT_TXN_HOME'])
sys.path.insert(0, os.environ['DISKCACHE_HOME'])

import fanout_txn  # noqa: E402

CACHE_DIR = os.environ['TXN_CACHE_DIR']
WORKER_ID = int(os.environ['STRESS_WORKER_ID'])
ITERATIONS = int(os.environ.get('STRESS_ITERATIONS', '15'))
SHARDS = int(os.environ.get('TXN_SHARDS', '8'))


def main():
    cache = fanout_txn.TransactionalFanoutCache(CACHE_DIR, shards=SHARDS)
    try:
        for i in range(ITERATIONS):
            token = 'w%d-g%d' % (WORKER_ID, i)
            # Keys are derived so each pair spans two shards and different
            # workers touch overlapping key spaces.
            left = 'stress-left-%d' % (i % 4)
            right = 'stress-right-%d' % (i % 4)
            with cache.transact() as txn:
                txn.set(left, token, tag=token)
                txn.set(right, token)
            # Write a confirmation row the driver can count.
            cache.set('confirm-w%d-g%d' % (WORKER_ID, i), token)
            time.sleep(0.002)
    finally:
        cache.close()


if __name__ == '__main__':
    main()
