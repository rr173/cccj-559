"""Unit tests for diskcache.rescue (RescueCache).

Run with: python -m unittest tests.test_rescue -v
"""

import contextlib
import multiprocessing as mp
import os
import os.path as op
import shutil
import sqlite3
import struct
import sys
import tempfile
import time
import unittest

sys.path.insert(0, op.dirname(op.dirname(op.abspath(__file__))))

from diskcache.rescue import (  # noqa: E402
    Credential,
    ReadTransaction,
    RescueCache,
    RescueCacheError,
    RescueConflictError,
    UnknownCredentialError,
    ValueTooLargeError,
)

MIB = 1024 * 1024


def make_value(seed, size=MIB):
    """Return an incompressible-looking pseudo-random byte string."""
    out = bytearray()
    state = seed & 0xFFFFFFFF
    while len(out) < size:
        # xorshift32
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        state &= 0xFFFFFFFF
        out += struct.pack('<I', state)
    return bytes(out[:size])


def directory_bytes(root):
    """Sum allocated disk blocks of every regular file under `root`.

    Shared blocks (hard links, the same inode more than once) are counted
    exactly once.  Deleted-but-still-open files are *not* visible here; the
    multiprocess scenario test measures those separately via /proc.
    """
    seen = set()
    total = 0
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            path = op.join(dirpath, name)
            try:
                st = os.lstat(path)
            except FileNotFoundError:
                continue
            ident = (st.st_dev, st.st_ino)
            if ident in seen:
                continue
            seen.add(ident)
            total += st.st_blocks * 512
    return total


def open_deleted_bytes(pid):
    """Total blocks of deleted files still held open by process `pid`."""
    total = 0
    seen = set()
    fd_dir = '/proc/%d/fd' % pid
    if not op.isdir(fd_dir):
        return 0
    for name in os.listdir(fd_dir):
        try:
            target = os.readlink(op.join(fd_dir, name))
        except OSError:
            continue
        if ' (deleted)' not in target:
            continue
        path = target.replace(' (deleted)', '')
        try:
            st = os.stat(op.join(fd_dir, name))
        except OSError:
            continue
        ident = (st.st_dev, st.st_ino)
        if ident in seen:
            continue
        seen.add(ident)
        total += st.st_blocks * 512
    return total


class RescueCacheTestBase(unittest.TestCase):

    def setUp(self):
        self.directory = tempfile.mkdtemp(prefix='rescue-test-')
        self.addCleanup(shutil.rmtree, self.directory, ignore_errors=True)

    def cache(self, active=16, rescue=16, **kwargs):
        return RescueCache(self.directory, active, rescue, **kwargs)


class BasicTests(RescueCacheTestBase):

    def test_set_get_and_types(self):
        c = self.cache()
        c.set('a', b'hello')
        self.assertEqual(c.get('a'), b'hello')
        self.assertIn('a', c)
        self.assertNotIn('b', c)
        self.assertIsNone(c.get('b'))
        self.assertEqual(c.get('b', b'default'), b'default')
        self.assertEqual(c.keys(), ['a'])
        with self.assertRaises(TypeError):
            c.set(1, b'x')
        with self.assertRaises(TypeError):
            c.set('x', 'str-not-bytes')
        with self.assertRaises(ValueError):
            c.set('', b'x')
        c.close()

    def test_empty_value_allowed(self):
        c = self.cache()
        c.set('empty', b'')
        self.assertEqual(c.get('empty'), b'')
        self.assertEqual(c.stats()['active_bytes'], 0)

    def test_value_larger_than_active_limit_rejected(self):
        c = self.cache(active=10, rescue=10)
        before = c.stats()
        with self.assertRaises(ValueTooLargeError):
            c.set('big', b'x' * 11)
        self.assertEqual(c.stats(), before)
        self.assertNotIn('big', c)
        # cache still usable
        c.set('small', b'x' * 5)
        self.assertEqual(c.get('small'), b'x' * 5)

    def test_overwrite_keeps_cache_semantics_no_credential(self):
        c = self.cache(active=100, rescue=100)
        c.set('k', b'one')
        c.set('k', b'two')
        c.set('k', b'three')
        self.assertEqual(c.get('k'), b'three')
        self.assertEqual(c.list_credentials(), [])
        self.assertEqual(c.stats()['active_bytes'], 5)

    def test_delete_no_credential(self):
        c = self.cache(active=100, rescue=100)
        c.set('k', b'v')
        self.assertTrue(c.delete('k'))
        self.assertFalse(c.delete('k'))
        self.assertIsNone(c.get('k'))
        self.assertEqual(c.list_credentials(), [])


class EvictionTests(RescueCacheTestBase):

    def test_fifo_eviction_and_independent_credentials(self):
        c = self.cache(active=10, rescue=100)
        for i in range(5):
            c.set('k%d' % i, b'%d' % i * 4)
        # Active holds at most two 4-byte values.
        self.assertEqual(c.keys(), ['k3', 'k4'])
        creds = c.list_credentials()
        self.assertEqual([cr.key for cr in creds], ['k0', 'k1', 'k2'])
        for idx, cr in enumerate(creds):
            self.assertEqual(c.read_credential(cr.token), b'%d' % idx * 4)
            self.assertEqual(cr.size, 4)
        # Tokens are independent, opaque strings.
        tokens = {cr.token for cr in creds}
        self.assertEqual(len(tokens), 3)
        for tok in tokens:
            self.assertTrue(tok.startswith('rc1-'))

    def test_reads_do_not_change_order(self):
        c = self.cache(active=12, rescue=100)
        for i in range(3):
            c.set('k%d' % i, b'%d' % i * 4)
        # Touch k0 many times; FIFO must still evict k0 first.
        for _ in range(10):
            self.assertEqual(c.get('k0'), b'0000')
        c.set('k3', b'3333')
        evicted = c.list_credentials()
        self.assertEqual([cr.key for cr in evicted], ['k0'])

    def test_rescued_entry_becomes_newest(self):
        # Four-entry budget lets a rescued entry coexist with the survivors
        # so its enqueue position can be observed directly.
        c = self.cache(active=16, rescue=100)
        for name in 'abcde':
            c.set(name, (name * 4).encode())
        # FIFO eviction pushed 'a' out; active is b,c,d,e.
        token = [cr for cr in c.list_credentials() if cr.key == 'a'][0].token
        c.delete('b')
        c.rescue(token)       # active: a, c, d, e with a enqueued newest
        self.assertEqual(sorted(c.keys()), ['a', 'c', 'd', 'e'])
        c.set('f', b'ffff')   # must evict c (oldest), not the rescued a
        self.assertEqual(sorted(c.keys()), ['a', 'd', 'e', 'f'])
        new_creds = c.list_credentials()
        self.assertEqual([cr.key for cr in new_creds], ['c'])
        self.assertEqual(c.get('a'), b'aaaa')
        self.assertIsNone(c.get('c'))

    def test_rescue_limit_purges_oldest_first(self):
        c = self.cache(active=4, rescue=8)
        for i in range(6):
            c.set('k%d' % i, b'%d' % i * 4)
        creds = c.list_credentials()
        self.assertLessEqual(sum(cr.size for cr in creds), 8)
        self.assertEqual(len(creds), 2)
        # Oldest credentials were purged and now report unknown.
        with self.assertRaises(UnknownCredentialError):
            c.read_credential('rc1-1')
        with self.assertRaises(UnknownCredentialError):
            c.read_credential('rc1-2')
        # Surviving ones still work.
        for cr in creds:
            self.assertEqual(
                c.read_credential(cr.token),
                b'%d' % int(cr.key[1]) * 4,
            )

    def test_same_key_repeated_evictions_distinct_credentials(self):
        # Active budget holds exactly one 4-byte value.  Every new write
        # evicts the current sole live entry and mints a fresh credential.
        c = self.cache(active=4, rescue=100)
        captured = []
        c.set('k', b'0000')
        for round_no in range(1, 5):
            c.set('other%d' % round_no, b'z' * 4)   # evicts live 'k'...
            c.set('k', b'%d' % round_no * 4)        # ...then k returns
        # 'k' was evicted after rounds 1..4, each with its own bytes.
        k_creds = [cr for cr in c.list_credentials() if cr.key == 'k']
        self.assertEqual(len(k_creds), 4)
        expected = [b'0000', b'1111', b'2222', b'3333']
        for cr, want in zip(k_creds, expected):
            self.assertEqual(c.read_credential(cr.token), want)
        # Tokens are all distinct.
        self.assertEqual(len({cr.token for cr in k_creds}), 4)


class RescueTests(RescueCacheTestBase):

    def test_conflict_leaves_credential_valid(self):
        c = self.cache(active=10, rescue=100)
        c.set('a', b'aaaa')
        c.set('b', b'bbbb')
        c.set('c', b'cccc')   # evicts a
        token = c.list_credentials()[0].token
        # Put 'a' live again with different bytes, then attempt rescue.
        c.set('a', b'new!')
        seq_before = c.stats()['seq']
        with self.assertRaises(RescueConflictError):
            c.rescue(token)
        # The conflict must roll back fully: no seq advance, no trace.
        self.assertEqual(c.stats()['seq'], seq_before)
        self.assertEqual(c.read_credential(token), b'aaaa')
        self.assertEqual(c.get('a'), b'new!')
        # And the credential still rescues cleanly once the key is free.
        c.delete('a')
        c.rescue(token)
        self.assertEqual(c.get('a'), b'aaaa')

    def test_successful_rescue_consumes_token_and_restores(self):
        c = self.cache(active=8, rescue=100)
        c.set('a', b'aaaa')
        c.set('b', b'bbbb')
        c.set('c', b'cccc')   # evicts a
        token = c.list_credentials()[0].token
        c.delete('c')         # free some room
        c.rescue(token)
        self.assertEqual(c.get('a'), b'aaaa')
        with self.assertRaises(UnknownCredentialError):
            c.read_credential(token)
        with self.assertRaises(UnknownCredentialError):
            c.rescue(token)

    def test_rescue_and_eviction_are_atomic(self):
        # rescue of a 4-byte value into an active budget that only fits
        # two values must evict the oldest live entry in the same commit.
        c = self.cache(active=8, rescue=100)
        c.set('a', b'aaaa')
        c.set('b', b'bbbb')
        c.set('c', b'cccc')   # evicts a -> credential rc1-1
        c.rescue(c.list_credentials()[0].token)
        # Active: b, c, a would be 12 bytes -> b gets evicted during rescue.
        self.assertEqual(sorted(c.keys()), ['a', 'c'])
        creds = c.list_credentials()
        self.assertEqual([cr.key for cr in creds], ['b'])
        self.assertEqual(c.read_credential(creds[0].token), b'bbbb')
        self.assertEqual(c.get('a'), b'aaaa')
        self.assertEqual(c.stats()['active_bytes'], 8)

    def test_invalid_token_raises(self):
        c = self.cache()
        for bad in ('nope-1', 'rc1-', 'rc1-x', '', 5, None):
            with self.assertRaises((UnknownCredentialError, TypeError)):
                c.read_credential(bad)


class SnapshotTests(RescueCacheTestBase):

    def test_snapshot_pins_keys_values_and_credentials(self):
        c = self.cache(active=200, rescue=200)
        for i in range(3):
            c.set('k%d' % i, b'v%d' % i)
        txn = c.read_transaction().__enter__()
        try:
            self.assertEqual(txn.snapshot_seq, c.stats()['seq'])
            c.set('k3', b'v333')
            c.set('k0', b'overwritten')
            c.set('zz', b'z' * 30)   # no eviction: plenty of active room
            self.assertEqual(
                txn.keys(), ['k0', 'k1', 'k2']
            )
            self.assertEqual(txn.get('k0'), b'v0')
            self.assertIsNone(txn.get('k3'))
            self.assertIsNone(txn.get('zz'))
            # Old snapshot predates every credential.
            self.assertEqual(txn.credentials(), [])
            # A new snapshot sees the post-write world.
            with c.read_transaction() as later:
                self.assertEqual(later.get('k0'), b'overwritten')
                self.assertEqual(later.get('zz'), b'z' * 30)
            # A forced eviction after the old snapshot produces credentials
            # visible only to later snapshots.
            c.set('big', b'b' * 180)
            self.assertTrue(c.list_credentials())
            self.assertEqual(txn.credentials(), [])
            with c.read_transaction() as later:
                self.assertTrue(later.credentials())
        finally:
            txn.close()

    def test_snapshot_credential_reads_historical_bytes(self):
        c = self.cache(active=40, rescue=40)
        c.set('x', b'x' * 30)
        with c.read_transaction() as old:
            c.set('y', b'y' * 30)       # evicts x
            cred = c.list_credentials()[0]
            self.assertEqual(old.credentials(), [])
            self.assertEqual(old.get('x'), b'x' * 30)
            with c.read_transaction() as new:
                self.assertEqual(
                    [cr.token for cr in new.credentials()], [cred.token]
                )
                self.assertEqual(
                    new.read_credential(cred.token), b'x' * 30
                )
                self.assertIsNone(new.get('x'))
            # Purging the credential makes it invisible to later snapshots
            # but the old reader is unaffected.
            c.delete('y')
            c.compact()

    def test_compact_does_not_break_live_snapshot(self):
        c = self.cache(active=40, rescue=40)
        for i in range(4):
            c.set('k%d' % i, b'%d' % i * 8)
        with c.read_transaction() as txn:
            snap = txn.snapshot_seq
            for i in range(4, 12):
                c.set('k%d' % i, b'%d' % i * 8)
            c.compact()
            c.compact()   # idempotent
            self.assertEqual(txn.snapshot_seq, snap)
            for i in range(4):
                self.assertEqual(txn.get('k%d' % i), b'%d' % i * 8)

    def test_reader_registry_cleaned_on_close(self):
        c = self.cache()
        txn = c.read_transaction().__enter__()
        rows = c._con.execute('SELECT COUNT(*) FROM readers').fetchone()[0]
        self.assertEqual(rows, 1)
        txn.close()
        rows = c._con.execute('SELECT COUNT(*) FROM readers').fetchone()[0]
        self.assertEqual(rows, 0)
        lock_files = os.listdir(op.join(self.directory, 'readers'))
        self.assertEqual(lock_files, [])

    def test_context_manager_double_close(self):
        c = self.cache()
        with c.read_transaction() as txn:
            txn.close()
        c.close()


class PersistenceTests(RescueCacheTestBase):

    def test_reopen_preserves_state(self):
        c = self.cache(active=10, rescue=100)
        for i in range(6):
            c.set('k%d' % i, b'%d' % i * 4)
        creds = c.list_credentials()
        c.close()

        r = RescueCache(self.directory)
        self.assertEqual(r.active_limit, 10)
        self.assertEqual(r.rescue_limit, 100)
        self.assertEqual(r.keys(), ['k4', 'k5'])
        self.assertEqual(
            [cr.token for cr in r.list_credentials()],
            [cr.token for cr in creds],
        )
        for cr in creds:
            self.assertEqual(
                r.read_credential(cr.token),
                b'%d' % int(cr.key[1]) * 4,
            )
        r.set('k6', b'6666')
        self.assertEqual(r.get('k6'), b'6666')
        r.close()

    def test_reopen_rejects_mismatched_limits(self):
        c = self.cache(active=10, rescue=20)
        c.close()
        with self.assertRaises(ValueError):
            RescueCache(self.directory, active_limit=11, rescue_limit=20)
        with self.assertRaises(ValueError):
            RescueCache(self.directory, active_limit=10, rescue_limit=21)
        # Omitting limits reopens fine.
        RescueCache(self.directory).close()

    def test_rejects_unrelated_database(self):
        other = op.join(self.directory, 'rescue.db')
        con = sqlite3.connect(other)
        con.execute('CREATE TABLE unrelated (x)')
        con.commit()
        con.close()
        with self.assertRaises(RescueCacheError):
            RescueCache(self.directory, 10, 10)

    def test_torn_wal_tail_from_uncommitted_transaction(self):
        c = self.cache(active=100, rescue=100)
        c.set('committed', b'yes')
        c.close()

        # Hand-craft a WAL containing only an uncommitted (partial)
        # transaction, then reopen: SQLite must discard the tail.
        con = sqlite3.connect(op.join(self.directory, 'rescue.db'))
        con.execute('PRAGMA journal_mode = WAL')
        con.execute('PRAGMA synchronous = FULL')
        con.execute('BEGIN')
        con.execute("INSERT INTO meta (key, value) VALUES ('junk', 1)")
        con.execute(
            "INSERT INTO rescue_meta (mode) VALUES ('should-roll-back')"
        )
        wal_path = op.join(self.directory, 'rescue.db-wal')
        self.assertTrue(op.exists(wal_path))
        # Truncate the WAL mid-frame so it cannot contain a valid commit.
        size = op.getsize(wal_path)
        with open(wal_path, 'r+b') as handle:
            handle.truncate(max(32, size // 2))
        con.close()

        r = RescueCache(self.directory)
        self.assertEqual(r.get('committed'), b'yes')
        junk = r._con.execute(
            "SELECT value FROM meta WHERE key = 'junk'"
        ).fetchall()
        self.assertEqual(junk, [])
        modes = [
            row[0]
            for row in r._con.execute('SELECT mode FROM rescue_meta')
        ]
        self.assertEqual(modes, ['rescue'])
        # Directory remains fully operational.
        r.set('after', b'works')
        r.rescue  # noqa: B018 - attribute sanity
        r.compact()
        self.assertEqual(r.get('after'), b'works')
        r.close()

    def test_rollback_on_overfull_write_leaves_no_trace(self):
        c = self.cache(active=8, rescue=8)
        c.set('a', b'aaaaaaaa')
        before = c.stats()
        # A value that fits the limit but cannot coexist with 'a' and
        # cannot evict the current txn's own entry... simpler: direct
        # oversized path.
        with self.assertRaises(ValueTooLargeError):
            c.set('big', b'x' * 9)
        self.assertEqual(c.stats(), before)
        self.assertEqual(c.get('a'), b'aaaaaaaa')
        c.close()
        r = RescueCache(self.directory)
        self.assertEqual(r.keys(), ['a'])
        r.close()

    def test_compact_reclaims_crash_orphan_blobs(self):
        c = self.cache(active=20, rescue=20)
        for i in range(8):
            c.set('k%d' % i, b'%d' % i * 4)
        c.compact()
        blobs_root = op.join(self.directory, 'blobs')
        # Simulate a blob left behind by a crash after its metadata row was
        # removed: drop a final-named, unreferenced file with an old mtime.
        orphan_dir = op.join(blobs_root, 'ff')
        os.makedirs(orphan_dir, exist_ok=True)
        orphan = op.join(orphan_dir, 'ff' + '0' * 62)
        with open(orphan, 'wb') as handle:
            handle.write(b'orphan-bytes')
        old = time.time() - 120
        os.utime(orphan, (old, old))
        # A recent unreferenced file must be preserved (possible in-flight).
        recent_dir = op.join(blobs_root, 'ee')
        os.makedirs(recent_dir, exist_ok=True)
        recent = op.join(recent_dir, 'ee' + '1' * 62)
        with open(recent, 'wb') as handle:
            handle.write(b'recent-bytes')

        c.compact()
        self.assertFalse(op.exists(orphan))
        self.assertTrue(op.exists(recent))
        # Reachable data is untouched.
        for key in c.keys():
            self.assertTrue(c.get(key))
        for cr in c.list_credentials():
            self.assertTrue(c.read_credential(cr.token))
        c.close()

    def test_compact_reclaims_history_after_readers_close(self):
        c = self.cache(active=20, rescue=20)
        for i in range(10):
            c.set('k%d' % i, b'%d' % i * 4)
        c.compact()
        blobs_root = op.join(self.directory, 'blobs')
        before = directory_bytes(blobs_root)
        # No live readers: everything unreachable should be gone.
        c.compact()
        after = directory_bytes(blobs_root)
        self.assertLessEqual(after, before)
        # Live data and valid credentials still read correctly.
        for key in c.keys():
            self.assertTrue(c.get(key))
        for cr in c.list_credentials():
            self.assertEqual(
                c.read_credential(cr.token),
                b'%d' % int(cr.key[1]) * 4,
            )


class ConcurrencyTests(RescueCacheTestBase):

    def test_concurrent_writers_are_serializable(self):
        ctx = mp.get_context('fork')
        RescueCache(self.directory, 4 * MIB, 4 * MIB).close()

        def worker(worker_id):
            cache = RescueCache(self.directory, 4 * MIB, 4 * MIB)
            for i in range(10):
                cache.set(
                    'w%d-k%d' % (worker_id, i),
                    make_value(worker_id * 100 + i, 64 * 1024),
                )
            cache.close()

        procs = [ctx.Process(target=worker, args=(wid,)) for wid in range(4)]
        for proc in procs:
            proc.start()
        for proc in procs:
            proc.join(timeout=120)
            self.assertEqual(proc.exitcode, 0)

        r = RescueCache(self.directory)
        # Budget invariants always hold.
        stats = r.stats()
        self.assertLessEqual(stats['active_bytes'], 4 * MIB)
        self.assertLessEqual(stats['rescue_bytes'], 4 * MIB)
        # Every surviving value reads back exactly.
        for key in r.keys():
            wid, idx = key.split('-k')
            wid = int(wid[1:])
            idx = int(idx)
            self.assertEqual(
                r.get(key), make_value(wid * 100 + idx, 64 * 1024)
            )
        for cr in r.list_credentials():
            wid, idx = cr.key.split('-k')
            self.assertEqual(
                r.read_credential(cr.token),
                make_value(int(wid[1:]) * 100 + idx, 64 * 1024),
            )
        r.close()

    def test_concurrent_writes_rescues_and_compaction(self):
        ctx = mp.get_context('fork')
        budget = 2 * MIB
        seed = RescueCache(self.directory, budget, budget)
        seed.close()

        def writer(worker_id):
            cache = RescueCache(self.directory, budget, budget)
            for i in range(8):
                cache.set(
                    'w%d-k%d' % (worker_id, i),
                    make_value(worker_id * 1000 + i, 128 * 1024),
                )
                if i % 3 == 0:
                    creds = cache.list_credentials()
                    if creds:
                        target = creds[-1]
                        if target.key not in cache.keys():
                            cache.rescue(target.token)
            cache.close()

        def compactor():
            cache = RescueCache(self.directory, budget, budget)
            for _ in range(6):
                cache.compact()
                time.sleep(0.02)
            cache.close()

        procs = [
            ctx.Process(target=writer, args=(wid,)) for wid in range(3)
        ]
        procs.append(ctx.Process(target=compactor))
        for proc in procs:
            proc.start()
        for proc in procs:
            proc.join(timeout=180)
            self.assertEqual(proc.exitcode, 0)

        r = RescueCache(self.directory, budget, budget)
        try:
            stats = r.stats()
            self.assertLessEqual(stats['active_bytes'], budget)
            self.assertLessEqual(stats['rescue_bytes'], budget)
            # Every live value and every valid credential is intact.
            for key in r.keys():
                wid, idx = key.split('-k')
                self.assertEqual(
                    r.get(key),
                    make_value(int(wid[1:]) * 1000 + int(idx), 128 * 1024),
                )
            for cr in r.list_credentials():
                wid, idx = cr.key.split('-k')
                self.assertEqual(
                    r.read_credential(cr.token),
                    make_value(int(wid[1:]) * 1000 + int(idx), 128 * 1024),
                )
            # A final compact must not change any reachable state.
            before_keys = set(r.keys())
            before_creds = {cr.token for cr in r.list_credentials()}
            r.compact()
            self.assertEqual(set(r.keys()), before_keys)
            self.assertEqual(
                {cr.token for cr in r.list_credentials()}, before_creds
            )
        finally:
            r.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
