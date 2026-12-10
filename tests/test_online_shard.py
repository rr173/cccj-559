"""Tests for coordinated online FanoutCache shard-layout switching."""

import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from diskcache import Disk, FanoutCache, OnlineFanoutCache, switch_shards


class OnlineShardLayoutTests(unittest.TestCase):
    def setUp(self):
        self._temporary = tempfile.TemporaryDirectory(prefix='diskcache-online-test-')
        self.directory = self._temporary.name

    def tearDown(self):
        self._temporary.cleanup()

    def test_switch_preserves_keys_tags_expiry_and_conventional_layout(self):
        cache = OnlineFanoutCache(self.directory, shards=2, timeout=10.0)
        other = OnlineFanoutCache(self.directory, shards=2, timeout=10.0)

        expected = {}
        for index in range(240):
            key = 'key-%04d' % index
            value = {
                'index': index,
                'small': index if index % 2 else 'value-%d' % index,
                'file_blob': b'x' * 42000 if index % 11 == 0 else b'small-%d' % index,
            }
            cache.set(key, value, tag='tag-%d' % (index % 5), expire=3600)
            expected[key] = value

        cache.set('business-deleted', {'never': 'visible'})
        self.assertTrue(cache.delete('business-deleted'))

        cache.set('business-expired', 'gone', expire=0.01)
        time.sleep(0.05)

        meta = switch_shards(self.directory, 4, timeout=10.0)
        self.assertEqual((meta['generation'], meta['shards']), (2, 4))

        cache.reload()
        other.reload()
        self.assertEqual(cache.shards, 4)
        self.assertEqual(other.shards, 4)
        self.assertEqual(cache.generation, 2)
        self.assertEqual(other.generation, 2)

        # A stock FanoutCache opened with the new conventional shard count must
        # see the migrated directory as well.
        raw_four = FanoutCache(self.directory, shards=4, timeout=10.0)
        try:
            for key, value in expected.items():
                self.assertEqual(cache.get(key), value, msg='facade A missing/wrong: %s' % key)
                self.assertEqual(other.get(key), value, msg='facade B missing/wrong: %s' % key)
                self.assertEqual(raw_four.get(key), value, msg='raw FanoutCache wrong: %s' % key)

                tag = cache.get(key, tag=True)[1]
                self.assertEqual(tag, 'tag-%d' % (int(key.rsplit('-', 1)[1]) % 5))

            self.assertIsNone(cache.get('business-deleted'))
            self.assertIsNone(other.get('business-deleted'))
            self.assertFalse('business-deleted' in cache)

            self.assertIsNone(cache.get('business-expired'))
            self.assertIsNone(other.get('business-expired'))
            self.assertFalse('business-expired' in cache)
        finally:
            raw_four.close()
            cache.close()
            other.close()

        # Different destination shards independently assign rowid=1,2,...
        # Find such collisions and decode the keys through the logical key
        # column.  Every read must return the value for that exact key.
        duplicate_rowids = []
        for shard_index in range(4):
            database = os.path.join(self.directory, '%03d' % shard_index, 'cache.db')
            connection = sqlite3.connect(database)
            try:
                rows = connection.execute(
                    'SELECT rowid, key, raw FROM Cache ORDER BY rowid'
                ).fetchall()
            finally:
                connection.close()
            for rowid, db_key, raw in rows:
                duplicate_rowids.append((rowid, shard_index, db_key, raw))

        by_rowid = {}
        for record in duplicate_rowids:
            by_rowid.setdefault(record[0], []).append(record)
        collisions = [records for records in by_rowid.values() if len(records) > 1]
        self.assertTrue(collisions, 'expected repeated local rowids across shards')

        disk = Disk(self.directory)
        checked = 0
        for records in collisions[:30]:
            keys = [disk.get(db_key, raw) for _, _, db_key, raw in records]
            values = [cache.get(key) for key in keys]
            for key, value in zip(keys, values):
                if key in expected:
                    self.assertEqual(value, expected[key], msg='rowid collision cross-read for %r' % (key,))
                    checked += 1
        self.assertGreater(checked, 0)

        meta = switch_shards(self.directory, 2, timeout=10.0)
        self.assertEqual((meta['generation'], meta['shards']), (3, 2))
        cache.reload()
        other.reload()
        for key, value in expected.items():
            self.assertEqual(cache.get(key), value)
            self.assertEqual(other.get(key), value)

        raw_two = FanoutCache(self.directory, shards=2, timeout=10.0)
        try:
            for key, value in expected.items():
                self.assertEqual(raw_two.get(key), value)
        finally:
            raw_two.close()
            cache.close()
            other.close()

    def test_concurrent_threads_survive_repeated_switches(self):
        cache = OnlineFanoutCache(self.directory, shards=2, timeout=10.0, retry_seconds=10.0)
        stop = threading.Event()
        errors = []
        confirmed = {}
        confirmed_lock = threading.Lock()

        def worker(worker_id):
            sequence = 0
            while not stop.is_set():
                key = 'thread-%d-%05d' % (worker_id, sequence)
                value = {
                    'worker': worker_id,
                    'sequence': sequence,
                    'padding': 'p' * ((sequence % 37) * 1000),
                }
                try:
                    self.assertTrue(cache.set(key, value))
                    observed = cache.get(key)
                    self.assertEqual(observed, value)
                    with confirmed_lock:
                        confirmed[key] = value
                except Exception as error:  # noqa: BLE001
                    errors.append('%s: %r' % (type(error).__name__, error))
                    stop.set()
                    return
                sequence += 1

        threads = [threading.Thread(target=worker, args=(worker_id,), daemon=True)
                   for worker_id in range(4)]
        for thread in threads:
            thread.start()

        time.sleep(0.4)
        for target in (4, 2, 4, 2):
            meta = cache.switch_shards(target)
            self.assertEqual(meta['shards'], target)
            time.sleep(0.15)

        time.sleep(0.8)
        stop.set()
        for thread in threads:
            thread.join(timeout=30)
            self.assertFalse(thread.is_alive())

        self.assertEqual(errors, [])
        self.assertGreater(len(confirmed), 100)
        for key, value in confirmed.items():
            self.assertEqual(cache.get(key), value, msg='final mismatch for %s' % key)
        cache.close()


class TwoServiceHttpAcceptanceTests(unittest.TestCase):
    """Run the standalone two-process, concurrent-request acceptance driver."""

    def test_two_independent_services_switch_2_to_4_to_2(self):
        repository_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        script = os.path.join(
            repository_root, 'examples', 'online_shard_switch_check.py'
        )
        result = subprocess.run(
            [
                sys.executable,
                script,
                '--duration', '4',
                '--switch-at', '1',
                '--switch-back-at', '2.8',
                '--seed-count', '20',
                '--clients', '1',
            ],
            capture_output=True,
            text=True,
            timeout=240,
            check=False,
        )
        self.assertEqual(
            result.returncode,
            0,
            msg='stdout:\n%s\nstderr:\n%s' % (result.stdout[-6000:], result.stderr[-6000:]),
        )
        self.assertIn('ACCEPTANCE PASSED', result.stdout)
        self.assertIn('worker=s0-c0', result.stdout)
        self.assertIn('worker=s1-c0', result.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
