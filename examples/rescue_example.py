"""Usage example for the DiskCache rescue (salvage) mode.

The producer writes raster results into a shared cache directory.  When the
24 MiB active budget fills up, the oldest results are pushed out but kept
behind rescue credentials inside a separate 16 MiB rescue budget, instead of
being deleted outright.  An operator can later list the salvageable results,
read their exact original bytes through a credential, and put a selected
result back under its original key.

Run standalone:

    python examples/rescue_example.py
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from diskcache import (  # noqa: E402
    ReadTransaction,
    RescueCache,
    RescueConflictError,
    ValueTooLargeError,
)

MIB = 1024 * 1024


def raster_result(index):
    # Deterministic, hard-to-compress 4 MiB payload.
    pattern = bytes((index * 37 + offset) & 0xFF for offset in range(4096))
    return (pattern * ((4 * MIB) // len(pattern) + 1))[: 4 * MIB]


def main():
    directory = tempfile.mkdtemp(prefix='raster-rescue-')
    try:
        # Two independently configured byte budgets, counted by value length.
        cache = RescueCache(
            directory,
            active_limit=24 * MIB,   # live results
            rescue_limit=16 * MIB,   # results waiting to be salvaged
        )

        print('writing 12 distinct 4 MiB results ...')
        for index in range(1, 13):
            cache.set('result-%02d' % index, raster_result(index))

        stats = cache.stats()
        print(
            'live results: %d (%.0f MiB); salvageable credentials: %d'
            ' (%.0f MiB)'
            % (
                stats['active_count'],
                stats['active_bytes'] / MIB,
                stats['credential_count'],
                stats['rescue_bytes'] / MIB,
            )
        )

        # Every capacity-evicted value has its own credential, even when the
        # same key was evicted more than once.
        salvageable = cache.list_credentials()
        print('salvageable (oldest first):')
        for credential in salvageable:
            print(
                '  %s  key=%s  size=%d'
                % (credential.token, credential.key, credential.size)
            )

        oldest = salvageable[0]
        original_bytes = cache.read_credential(oldest.token)
        print(
            'credential %s references %d original bytes of %s'
            % (oldest.token, len(original_bytes), oldest.key)
        )

        # A long-lived reader pins its own commit point; writes and salvage by
        # other processes never change what this transaction observes.
        with cache.read_transaction() as snapshot:
            pinned_keys = sorted(snapshot.keys())
            print(
                'read transaction pinned at commit %d with %d live keys'
                % (snapshot.snapshot_seq, len(pinned_keys))
            )

            # Restore the oldest salvaged result.  Its key is no longer live,
            # so there is no conflict.  Any entry pushed out to make room, the
            # consumed credential and the new credential all change together.
            cache.rescue(oldest.token)
            print('restored %s using %s' % (oldest.key, oldest.token))

            # The snapshot still shows the world as it was when it opened.
            assert oldest.key not in snapshot.keys()
            assert sorted(snapshot.keys()) == pinned_keys

        # The latest view reflects the restoration.
        assert cache.get(oldest.key) == original_bytes
        cache.compact()
        print('after compact:', cache.stats())
        cache.close()

        # Conflict and oversized-write semantics, shown on a small cache so
        # the sequence is fully deterministic.
        demo_dir = tempfile.mkdtemp(prefix='rescue-demo-')
        demo = RescueCache(
            demo_dir,
            active_limit=10,
            rescue_limit=10,
        )
        try:
            demo.set('a', b'aaaa')
            demo.set('b', b'bbbb')
            demo.set('c', b'cccc')   # evicts 'a', mints a credential
            credential = demo.list_credentials()[0]
            assert credential.key == 'a'

            # Put the original key back live with different bytes, then try
            # to restore the evicted value: conflict, credential retained.
            demo.set('a', b'new!')
            try:
                demo.rescue(credential.token)
            except RescueConflictError:
                print(
                    'conflict on %r; credential %s retained for later'
                    % (credential.key, credential.token)
                )
            assert demo.read_credential(credential.token) == b'aaaa'

            # Once the live value is gone, the same credential works.
            demo.delete('a')
            demo.rescue(credential.token)
            assert demo.get('a') == b'aaaa'
            print('retry after removing the conflict restored %r' % 'a')

            # A single value larger than the active budget is rejected whole.
            try:
                demo.set('too-big', b'x' * 11)
            except ValueTooLargeError:
                print('oversized write rejected, nothing changed')
            demo_dir = demo.directory
            demo.close()
        finally:
            shutil.rmtree(demo_dir, ignore_errors=True)

        # Reopen the original directory in a fresh "process" and keep working.
        reopened = RescueCache(directory)
        print('reopened; still salvageable:', len(reopened.list_credentials()))
        reopened.compact()
        reopened.close()
    finally:
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == '__main__':
    main()
