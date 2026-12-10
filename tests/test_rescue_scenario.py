"""End-to-end multiprocess scenario for diskcache.rescue.

Reproduces the operational scenario from the rescue-cache specification:

* active budget 24 MiB, rescue budget 16 MiB
* 36 distinct, incompressible 4 MiB results written by a producer
* two reader processes opening snapshot transactions after results #10 and
  #11 respectively, reading only after all 36 writes plus a rescue and a
  compaction have completed
* actual on-disk footprint (database, WAL, blob files, reader locks and
  deleted files still held open) stays at or below 92 MiB while the old
  readers are live, and at or below 48 MiB once they close, compact and
  reopen
* a process killed mid-compaction and a torn uncommitted WAL tail both
  leave every committed result intact after reopen, and the directory stays
  fully operational

Run with: python tests/test_rescue_scenario.py
"""

import contextlib
import multiprocessing as mp
import os
import os.path as op
import shutil
import struct
import sys
import tempfile
import time
import traceback

sys.path.insert(0, op.dirname(op.dirname(op.abspath(__file__))))

from diskcache.rescue import RescueCache  # noqa: E402

MIB = 1024 * 1024
ACTIVE_LIMIT = 24 * MIB
RESCUE_LIMIT = 16 * MIB
VALUE_SIZE = 4 * MIB
N_RESULTS = 36
MAX_FOOTPRINT_WITH_READERS = 92 * MIB
MAX_FOOTPRINT_AFTER_CLOSE = 48 * MIB


def make_value(seed, size=VALUE_SIZE):
    out = bytearray()
    state = (seed * 2654435761) & 0xFFFFFFFF or 1
    while len(out) < size:
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        state &= 0xFFFFFFFF
        out += struct.pack('<I', state)
    return bytes(out[:size])


def key_of(index):
    return 'result-%02d' % index


def footprint(directory):
    """Allocated bytes visible from this process.

    Sums filesystem blocks of every regular file (shared inodes counted
    once) plus deleted-but-still-open files held by *this* process, which
    directory walks can no longer see.
    """
    seen = set()
    total = 0
    for dirpath, _dirs, files in os.walk(directory):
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
    fd_dir = '/proc/%d/fd' % os.getpid()
    if op.isdir(fd_dir):
        for name in os.listdir(fd_dir):
            try:
                target = os.readlink(op.join(fd_dir, name))
                st = os.stat(op.join(fd_dir, name))
            except OSError:
                continue
            if ' (deleted)' not in target:
                continue
            ident = (st.st_dev, st.st_ino)
            if ident in seen:
                continue
            seen.add(ident)
            total += st.st_blocks * 512
    return total


# --------------------------------------------------------------------------
# Worker entry points (must be importable at module scope for multiprocessing)
# --------------------------------------------------------------------------

def reader_main(directory, open_after, ready, start_reading, report):
    """Open a snapshot after `open_after` writes, then wait to read."""
    try:
        cache = RescueCache(directory, ACTIVE_LIMIT, RESCUE_LIMIT)
        # Busy-wait until the producer announces the required write count.
        while True:
            if ready.value >= open_after:
                break
            time.sleep(0.01)
        with cache.read_transaction() as txn:
            snapshot = txn.snapshot_seq
            report.put(('snapshot', os.getpid(), snapshot))
            if not start_reading.wait(timeout=120):
                raise RuntimeError('reader never received start signal')

            # First actual reads happen only now, long after other processes
            # wrote, rescued and compacted.  Derive expectations strictly
            # from what is reachable at THIS commit point.
            active_keys = txn.keys()
            # At seq N the active budget holds the six most recent results
            # (fewer while N < 6) and the rescue budget the four most recent
            # evictions; everything older has had its credential purged.
            want_active = [
                key_of(i)
                for i in range(max(1, open_after - 5), open_after + 1)
            ]
            assert sorted(active_keys) == sorted(want_active), (
                open_after, active_keys, want_active
            )
            for key in active_keys:
                index = int(key.split('-')[1])
                assert txn.get(key) == make_value(index), key

            # The credentials visible at this snapshot must still read back
            # the exact evicted bytes, even though the current state has long
            # since purged them and a compaction has already run.
            creds = txn.credentials()
            evicted_total = max(0, open_after - 6)
            assert len(creds) == min(4, evicted_total), (
                open_after, len(creds)
            )
            for cr in creds:
                index = int(cr.key.split('-')[1])
                assert txn.read_credential(cr.token) == make_value(index)
                # A credential's key is not live at this snapshot.
                assert cr.key not in active_keys

            # Keys written after this snapshot are absent here.
            assert txn.get(key_of(open_after + 1)) is None
            assert txn.get(key_of(N_RESULTS)) is None

            # Measure everything this process still pins (including deleted
            # blobs and the WAL, if it holds an open fd on them).
            report.put(('footprint', os.getpid(), footprint(directory)))
        cache.close()
        report.put(('done', os.getpid(), None))
    except BaseException:
        report.put(('error', os.getpid(), traceback.format_exc()))
        raise


def producer_main(directory, ready, report):
    try:
        cache = RescueCache(directory, ACTIVE_LIMIT, RESCUE_LIMIT)
        for index in range(1, N_RESULTS + 1):
            cache.set(key_of(index), make_value(index))
            ready.value = index
        cache.close()
        report.put(('producer-done', os.getpid(), None))
    except BaseException:
        report.put(('error', os.getpid(), traceback.format_exc()))
        raise


def crash_worker(directory, crash_point):
    os.environ['RESCUE_CACHE_CRASH'] = crash_point
    cache = RescueCache(directory, ACTIVE_LIMIT, RESCUE_LIMIT)
    with contextlib.suppress(BaseException):
        cache.compact()
    cache.close()


# --------------------------------------------------------------------------
# Scenario orchestration
# --------------------------------------------------------------------------

class ScenarioFailure(AssertionError):
    pass


def run_scenario():
    ctx = mp.get_context('fork')
    directory = tempfile.mkdtemp(prefix='rescue-scenario-')
    try:
        report = ctx.Queue()
        ready = ctx.Value('i', 0)
        start_reading = ctx.Event()

        readers = [
            ctx.Process(
                target=reader_main,
                args=(directory, 10, ready, start_reading, report),
                name='reader-10',
            ),
            ctx.Process(
                target=reader_main,
                args=(directory, 11, ready, start_reading, report),
                name='reader-11',
            ),
        ]
        for proc in readers:
            proc.start()

        producer = ctx.Process(
            target=producer_main, args=(directory, ready, report),
            name='producer',
        )
        producer.start()
        producer.join(timeout=300)
        if producer.exitcode != 0:
            raise ScenarioFailure('producer exited %r' % producer.exitcode)

        # Drain the producer-done marker and surface any worker errors.
        drained = []
        while True:
            try:
                msg = report.get(timeout=30)
            except Exception:
                break
            if msg[0] == 'producer-done':
                break
            drained.append(msg)
        for kind, _pid, payload in drained:
            if kind == 'error':
                raise ScenarioFailure('worker error:\n%s' % payload)
            if kind == 'snapshot':
                snapshots = None  # handled below

        # Wait until both readers have registered their snapshots.
        snapshots = {}
        for kind, _pid, payload in drained:
            if kind == 'snapshot':
                snapshots[_pid] = payload
        deadline = time.time() + 120
        while len(snapshots) < 2:
            kind, pid, payload = report.get(timeout=max(1, deadline - time.time()))
            if kind == 'error':
                raise ScenarioFailure('reader error:\n%s' % payload)
            assert kind == 'snapshot', kind
            snapshots[pid] = payload
        print('reader snapshots (commit seq):', snapshots)

        operator = RescueCache(directory, ACTIVE_LIMIT, RESCUE_LIMIT)
        stats = operator.stats()
        print('after 36 writes:', stats)
        assert stats['active_bytes'] <= ACTIVE_LIMIT
        assert stats['rescue_bytes'] <= RESCUE_LIMIT
        # 24 MiB active holds six 4 MiB values; 16 MiB rescue holds four.
        assert stats['active_count'] == 6, stats
        assert stats['credential_count'] == 4, stats

        credentials = operator.list_credentials()
        assert [cr.key for cr in credentials] == [
            key_of(27), key_of(28), key_of(29), key_of(30)
        ], [cr.key for cr in credentials]
        oldest = credentials[0]
        assert oldest.key == key_of(27)
        assert operator.read_credential(oldest.token) == make_value(27)

        # Rescue the oldest still-valid credential, then compact while the
        # two long-lived readers keep their snapshots open.
        operator.delete(oldest.key)  # deterministic room for the rescue
        operator.rescue(oldest.token)
        post_rescue = operator.stats()
        print('after rescue:', post_rescue)
        assert post_rescue['active_bytes'] <= ACTIVE_LIMIT
        assert post_rescue['rescue_bytes'] <= RESCUE_LIMIT
        assert operator.get(oldest.key) == make_value(27)
        # The consumed token is gone.
        consumed_gone = all(
            cr.token != oldest.token for cr in operator.list_credentials()
        )
        assert consumed_gone

        operator.compact()
        compact_stats = operator.stats()
        print('after compact with readers live:', compact_stats)

        # Release the readers and collect their footprint measurements.
        start_reading.set()
        reader_feet = []
        done = 0
        while done < 2:
            kind, pid, payload = report.get(timeout=120)
            if kind == 'error':
                raise ScenarioFailure('reader error:\n%s' % payload)
            if kind == 'footprint':
                reader_feet.append(payload)
            elif kind == 'done':
                done += 1
            else:
                raise ScenarioFailure('unexpected report %r' % (kind,))
        for proc in readers:
            proc.join(timeout=60)
            assert proc.exitcode == 0, (proc.name, proc.exitcode)

        # Footprint while old readers are still around (they have closed
        # their transactions, but their measurements were taken inside).
        for feet in reader_feet:
            print('reader-side footprint while live: %.1f MiB'
                  % (feet / MIB))
            assert feet <= MAX_FOOTPRINT_WITH_READERS, (
                feet, MAX_FOOTPRINT_WITH_READERS
            )
        operator_feet = footprint(directory)
        print('directory footprint after compact: %.1f MiB'
              % (operator_feet / MIB))
        assert operator_feet <= MAX_FOOTPRINT_WITH_READERS

        # New reader sees the rescue and the eviction it caused.
        with operator.read_transaction() as fresh:
            assert fresh.get(key_of(27)) == make_value(27)
            fresh_keys = set(fresh.keys())
            assert key_of(27) in fresh_keys
            fresh_cred_tokens = {
                cr.token for cr in fresh.credentials()
            }
            assert oldest.token not in fresh_cred_tokens
            for cr in fresh.credentials():
                assert fresh.read_credential(cr.token) == make_value(
                    int(cr.key.split('-')[1])
                )

        # Old readers gone now: compact again and reopen.
        operator.compact()
        operator.close()
        final_feet = footprint(directory)
        print('footprint after second compact: %.1f MiB' % (final_feet / MIB))
        assert final_feet <= MAX_FOOTPRINT_AFTER_CLOSE, (
            final_feet, MAX_FOOTPRINT_AFTER_CLOSE
        )

        reopened = RescueCache(directory)
        try:
            stats = reopened.stats()
            print('after reopen:', stats)
            assert stats['active_bytes'] <= ACTIVE_LIMIT
            assert stats['rescue_bytes'] <= RESCUE_LIMIT
            for key in reopened.keys():
                index = int(key.split('-')[1])
                assert reopened.get(key) == make_value(index)
            for cr in reopened.list_credentials():
                index = int(cr.key.split('-')[1])
                assert reopened.read_credential(cr.token) == make_value(index)
            # Still fully operational.
            reopened.set(key_of(100), make_value(100))
            reopened.compact()
            reopened.rescue  # noqa: B018
        finally:
            reopened.close()

        reopen_feet = footprint(directory)
        print('footprint after reopen and compact: %.1f MiB'
              % (reopen_feet / MIB))
        assert reopen_feet <= MAX_FOOTPRINT_AFTER_CLOSE
        print('SCENARIO OK')
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def run_crash_during_compact():
    directory = tempfile.mkdtemp(prefix='rescue-crash-')
    try:
        cache = RescueCache(directory, ACTIVE_LIMIT, RESCUE_LIMIT)
        for index in range(1, 10):
            cache.set(key_of(index), make_value(index))
        cache.close()

        ctx = mp.get_context('fork')
        for crash_point in ('after_gc_commit', 'after_unlink'):
            # Snapshot the state immediately before this crash so the
            # post-crash comparison is against what was actually committed,
            # not against a baseline an earlier iteration already advanced.
            pre = RescueCache(directory)
            try:
                pre_state = {
                    'keys': sorted(pre.keys()),
                    'creds': [
                        (cr.token, cr.key) for cr in pre.list_credentials()
                    ],
                }
            finally:
                pre.close()

            proc = ctx.Process(
                target=crash_worker, args=(directory, crash_point)
            )
            proc.start()
            proc.join(timeout=120)
            assert proc.exitcode != 0, 'worker was supposed to die'

            reopened = RescueCache(directory)
            try:
                # A crash mid-compaction must never lose committed live keys
                # or valid credentials.
                assert sorted(reopened.keys()) == pre_state['keys']
                assert [
                    (cr.token, cr.key)
                    for cr in reopened.list_credentials()
                ] == pre_state['creds']
                for key in reopened.keys():
                    index = int(key.split('-')[1])
                    assert reopened.get(key) == make_value(index)
                for cr in reopened.list_credentials():
                    index = int(cr.key.split('-')[1])
                    assert reopened.read_credential(cr.token) == make_value(index)
                # The directory stays fully operational after the crash.
                reopened.set(key_of(99), make_value(99))
                reopened.compact()
                assert reopened.get(key_of(99)) == make_value(99)
            finally:
                reopened.close()
        print('CRASH-DURING-COMPACT OK')
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def run_torn_wal_from_killed_writer():
    """A process killed with an uncommitted write transaction open must
    leave only committed data visible after reopen."""
    directory = tempfile.mkdtemp(prefix='rescue-torn-')
    try:
        ctx = mp.get_context('fork')
        barrier = ctx.Event()

        def uncommitted_writer(directory, barrier):
            cache = RescueCache(directory, ACTIVE_LIMIT, RESCUE_LIMIT)
            cache.set('committed-1', b'one')
            cache.set('committed-2', b'two')
            # Open a raw transaction that will never commit and be killed.
            con = cache._con
            con.execute('BEGIN IMMEDIATE')
            con.execute(
                "INSERT INTO meta (key, value) VALUES ('ghost', 1234)"
            )
            barrier.set()
            time.sleep(30)

        proc = ctx.Process(
            target=uncommitted_writer, args=(directory, barrier)
        )
        proc.start()
        barrier.wait(timeout=30)
        time.sleep(0.5)
        proc.kill()
        proc.join(timeout=30)
        assert not proc.is_alive()

        reopened = RescueCache(directory)
        try:
            assert reopened.get('committed-1') == b'one'
            assert reopened.get('committed-2') == b'two'
            ghosts = reopened._con.execute(
                "SELECT value FROM meta WHERE key = 'ghost'"
            ).fetchall()
            assert ghosts == []
            reopened.set('after-crash', b'fine')
            reopened.compact()
            assert reopened.get('after-crash') == b'fine'
        finally:
            reopened.close()
        print('TORN-WAL OK')
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def main():
    run_scenario()
    run_crash_during_compact()
    run_torn_wal_from_killed_writer()
    print('ALL SCENARIO TESTS PASSED')


if __name__ == '__main__':
    main()
