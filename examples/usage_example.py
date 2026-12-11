"""Usage example for the recoverable cross-shard transaction API.

Run directly (diskcache just needs to be importable)::

    python3 -I examples/usage_example.py
"""

import os
import shutil
import sys
import tempfile

# Make the package importable when run straight from a checkout.
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

from fanout_txn import TransactionalFanoutCache  # noqa: E402


def main():
    cache_dir = tempfile.mkdtemp(prefix='raster-cache-')
    try:
        # Same constructor surface as diskcache.FanoutCache plus a lock
        # timeout. The on-disk layout stays fully compatible: ordinary
        # single-key reads and writes behave exactly like FanoutCache.
        cache = TransactionalFanoutCache(cache_dir, shards=8)

        # --- ordinary single-key usage keeps working ---------------------
        cache.set('index:tile-set', {'tiles': []}, tag='index')
        cache['tile:0:0'] = b'raw-png-bytes'

        # --- a cross-shard atomic update ---------------------------------
        # The two tile keys and the index key hash to different shards.
        with cache.transact() as txn:
            txn.set('tile:0:1', b'more-png-bytes', tag='zoom-12')
            txn.set('tile:1:0', b'and-more-bytes', tag='zoom-12')
            # The index and the running total are updated in the same unit
            # so they can never reference a half-written batch.
            txn.set('index:tile-set',
                    {'tiles': ['tile:0:1', 'tile:1:0']}, tag='index')
            txn.set('totals:bytes', 26)
            txn.delete('tile:0:0')  # a delete participates in the txn too

        print('after commit:')
        print('  index      =', cache.get('index:tile-set'))
        print('  total      =', cache.get('totals:bytes'))
        print('  tile 0:0   =', cache.get('tile:0:0', default='<deleted>'))
        print('  tile 0:1   =', cache.get('tile:0:1'))

        # --- a failed transaction leaves no trace ------------------------
        try:
            with cache.transact() as txn:
                txn.set('ghost-key', 'must never appear')
                raise RuntimeError('tile computation failed')
        except RuntimeError:
            pass
        assert cache.get('ghost-key') is None
        print('\nfailed txn left nothing behind: ghost-key =',
              cache.get('ghost-key'))

        # --- reopening the cache preserves every confirmed write ---------
        cache.close()
        reopened = TransactionalFanoutCache(cache_dir, shards=8)
        assert reopened.get('totals:bytes') == 26
        assert reopened.get('index:tile-set') == {
            'tiles': ['tile:0:1', 'tile:1:0']
        }
        print('reopened cache still has total =',
              reopened.get('totals:bytes'))
        reopened.close()
        print('\nOK')
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


if __name__ == '__main__':
    main()
