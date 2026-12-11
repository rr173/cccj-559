"""Backup/restore tests: consistency, incrementality, crash safety.

Run directly (standard library only)::

    python3 -I fanout_txn/tests/test_backup.py

The tests cover the operational requirements for backing up a shared,
multi-process transactional fanout cache to a second disk and rebuilding any
completed point on a machine without the source cache:

* every backup is one complete commit point even while writers commit across
  shards (never a split transaction);
* two overlapping backups each keep the view they started from;
* a key deleted between backups is absent from the later point;
* a second backup only costs the space of what changed (here 2 replaced 1 MiB
  values; the whole directory grows by well under 6 MiB);
* a backup process killed mid-flight leaves earlier points intact and does not
  publish an incomplete point;
* a source cache with an interrupted transaction (pending or partially applied
  journal row) still yields a backup that preserves every confirmed commit;
* restore works from the backup directory alone.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
FANOUT_TXN_HOME = os.path.dirname(HERE)
DISKCACHE_HOME = os.path.dirname(FANOUT_TXN_HOME)
WORKER = os.path.join(HERE, 'backup_worker.py')
PYTHON = sys.executable

sys.path.insert(0, FANOUT_TXN_HOME)
sys.path.insert(0, DISKCACHE_HOME)

import fanout_txn  # noqa: E402

PASS = 0
FAILURES = []

MIB = 1 << 20
# Two replaced 1 MiB values -> at most ~3 MiB of new blob bytes.  The stated
# budget for one incremental round is 6 MiB.
INCREMENTAL_BUDGET = 6 * MIB


def check(name, condition, detail=''):
    global PASS
    if condition:
        PASS += 1
        print('  ok   %s' % name)
    else:
        FAILURES.append((name, detail))
        print('  FAIL %s %s' % (name, detail))


def new_dir(prefix='backup-test-'):
    return tempfile.mkdtemp(prefix=prefix)


def total_size(path):
    size = 0
    for dirpath, _dirnames, filenames in os.walk(path):
        for name in filenames:
            try:
                size += os.path.getsize(os.path.join(dirpath, name))
            except OSError:
                pass
    return size


def worker_env(cache_dir, backup_dir, **extra):
    env = dict(os.environ)
    env['FANOUT_TXN_HOME'] = FANOUT_TXN_HOME
    env['DISKCACHE_HOME'] = DISKCACHE_HOME
    env['BK_CACHE_DIR'] = cache_dir
    env['BK_SHARDS'] = '8'
    if backup_dir is not None:
        env['BK_BACKUP_DIR'] = backup_dir
    env.update(extra)
    return env


def run_worker(args, cache_dir, backup_dir, expect=0, **extra):
    proc = subprocess.run(
        [PYTHON, '-I', WORKER] + list(args),
        env=worker_env(cache_dir, backup_dir, **extra),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if expect is not None and proc.returncode != expect:
        raise AssertionError(
            'worker %r exited %s\nstdout=%r\nstderr=%r'
            % (args, proc.returncode, proc.stdout, proc.stderr)
        )
    return proc


def reopen(cache_dir, shards=8):
    return fanout_txn.TransactionalFanoutCache(cache_dir, shards=shards)


# ------------------------------------------------------------------- tests
def test_space_budget_and_points():
    print('test: full + incremental budget, deletes, both points restore')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        keys = ['tile-%02d' % index for index in range(64)]
        shards = set()
        originals = {}
        for index, key in enumerate(keys):
            # 1 MiB of distinct, poorly compressible filler per key.
            value = bytes([index]) * MIB + os.urandom(MIB // 2)
            originals[key] = value
            cache.set(key, value)
            shards.add(cache.shard_index(key))
        check('64 keys span all 8 shards', shards == set(range(8)),
              detail=str(sorted(shards)))

        full = cache.backup_full(backup_dir)
        full_size = total_size(backup_dir)

        # One transaction replaces two values and deletes a third; the other
        # 61 keys are untouched.
        replaced = {
            keys[0]: b'R0' + os.urandom(MIB - 2),
            keys[1]: b'R1' + os.urandom(MIB - 2),
        }
        with cache.transact() as txn:
            txn.set(keys[0], replaced[keys[0]])
            txn.set(keys[1], replaced[keys[1]])
            txn.delete(keys[2])
        incremental = cache.backup_incremental(backup_dir)
        incremental_size = total_size(backup_dir)
        delta = incremental_size - full_size
        check('incremental net growth within 6 MiB budget',
              delta <= INCREMENTAL_BUDGET,
              detail='%d bytes (%.2f MiB)' % (delta, delta / MIB))
        check('incremental still holds only what changed',
              delta < 4 * MIB, detail='%d bytes' % delta)
        check('two completed points listed',
              cache.list_backups(backup_dir) == [full.id, incremental.id],
              detail=str(cache.list_backups(backup_dir)))
        cache.close()

        # Restore the full point on an independent directory.
        restore_full = os.path.join(root, 'restore-full')
        fanout_txn.restore_backup(backup_dir, restore_full, point=full.id)
        restored = reopen(restore_full)
        check('full point: key count', len(restored) == 64,
              detail=str(len(restored)))
        check('full point: all original bytes exact',
              all(restored.get(key) == originals[key] for key in keys))
        check('full point: key deleted later is present',
              restored.get(keys[2]) == originals[keys[2]])
        restored.close()

        # Restore the incremental point.
        restore_incr = os.path.join(root, 'restore-incr')
        fanout_txn.restore_backup(backup_dir, restore_incr,
                                  point=incremental.id)
        restored = reopen(restore_incr)
        check('incremental point: deleted key is missing',
              restored.get(keys[2]) is None)
        check('incremental point: key count 63', len(restored) == 63,
              detail=str(len(restored)))
        check('incremental point: replaced values are new bytes',
              all(restored.get(key) == value
                  for key, value in replaced.items()))
        check('incremental point: untouched values exact',
              all(restored.get(key) == originals[key]
                  for key in keys[3:]))
        restored.close()

        # Restore source is not needed: copy the backup directory alone to a
        # new location and restore from there.
        moved = os.path.join(root, 'backup-copy')
        shutil.copytree(backup_dir, moved)
        restore_moved = os.path.join(root, 'restore-moved')
        fanout_txn.restore_backup(moved, restore_moved, point=full.id)
        restored = reopen(restore_moved)
        check('restore from a copy without the source cache',
              restored.get(keys[0]) == originals[keys[0]])
        restored.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_deleted_key_and_latest_default():
    print('test: newest point is the default and reflects a delete')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        cache.set('keep', b'k')
        cache.set('gone', b'g')
        cache.backup_full(backup_dir)
        cache.delete('gone')
        latest = cache.backup_incremental(backup_dir)
        cache.close()

        restored_dir = os.path.join(root, 'restore')
        fanout_txn.restore_backup(backup_dir, restored_dir)  # newest
        restored = reopen(restored_dir)
        check('default restore uses newest point', latest.key_count == 1)
        check('kept key present', restored.get('keep') == b'k')
        check('deleted key absent', restored.get('gone') is None)
        restored.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_overlapping_backups_keep_their_own_view():
    print('test: two overlapping backups each keep their start view')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        cache.set('state', b'v1')
        cache.close()

        # Backup A starts first but is made slow inside its copy phase; B
        # starts later (after state changed) and finishes first.
        slow_a = r'''
import os, sys, time
sys.path[:0] = [os.environ['FANOUT_TXN_HOME'], os.environ['DISKCACHE_HOME']]
import fanout_txn
import fanout_txn.backup as backup_mod
real = backup_mod._publish_bytes
def slow(data, backup_dir, digest):
    time.sleep(0.6)
    return real(data, backup_dir, digest)
backup_mod._publish_bytes = slow
cache = fanout_txn.TransactionalFanoutCache(os.environ['BK_CACHE_DIR'],
                                            shards=8)
cache.backup_full(os.environ['BK_BACKUP_DIR'])
cache.close()
'''
        env = worker_env(cache_dir, backup_dir)
        proc_a = subprocess.Popen([PYTHON, '-I', '-c', slow_a], env=env,
                                  stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE)
        # Wait until A has taken its snapshot and is inside the copy phase,
        # then change the state and take backup B to completion.
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if fanout_txn.list_backups(backup_dir) is not None:
                # A publishes nothing until it finishes; detect its staging
                # directory instead.
                staging = os.path.join(cache_dir, 'fanout-txn',
                                       'backup-staging')
                if os.path.isdir(staging) and os.listdir(staging):
                    break
            time.sleep(0.02)
        cache = reopen(cache_dir)
        cache.set('state', b'v2')
        point_b = cache.backup_full(os.path.join(root, 'backup-b'))
        cache.close()
        out, err = proc_a.communicate(timeout=120)
        check('slow backup A finished', proc_a.returncode == 0,
              detail=repr(err))
        points_a = fanout_txn.list_backups(backup_dir)
        check('backup A completed', len(points_a) == 1, detail=str(points_a))

        restored_a = os.path.join(root, 'restore-a')
        fanout_txn.restore_backup(backup_dir, restored_a, point=points_a[0])
        cache = reopen(restored_a)
        check('A keeps the view it started with', cache.get('state') == b'v1',
              detail=str(cache.get('state')))
        cache.close()

        restored_b = os.path.join(root, 'restore-b')
        fanout_txn.restore_backup(os.path.join(root, 'backup-b'),
                                  restored_b, point=point_b.id)
        cache = reopen(restored_b)
        check('B has the later view', cache.get('state') == b'v2',
              detail=str(cache.get('state')))
        cache.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_writers_never_split_a_transaction():
    print('test: backups taken during concurrent cross-shard transactions '
          'and culling never split one')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        cache.set('baseline', b'base')
        cache.backup_full(backup_dir)
        cache.close()

        env = worker_env(cache_dir, None)
        env['BK_SECONDS'] = '8'
        writers = [
            subprocess.Popen([PYTHON, '-I', WORKER, mode], env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            for mode in ('writer', 'writer', 'maintain')
        ]
        points = []
        deadline = time.monotonic() + 7.0
        try:
            cache = reopen(cache_dir)
            # Wait until the writers have produced some state, then take
            # backups continuously until they stop.
            time.sleep(0.3)
            while time.monotonic() < deadline:
                points.append(cache.backup_incremental(backup_dir))
                time.sleep(0.05)
            cache.close()
        finally:
            for proc in writers:
                out, err = proc.communicate(timeout=60)
                check('writer/maintenance process exited cleanly',
                      proc.returncode == 0, detail=repr(err))

        check('several backups completed during the writes',
              len(points) >= 2, detail=str(len(points)))
        mixed = []
        for point in points:
            restored_dir = os.path.join(root, 'restore-%s' % point.id[-8:])
            fanout_txn.restore_backup(backup_dir, restored_dir,
                                      point=point.id)
            restored = reopen(restored_dir)
            try:
                if restored.get('baseline') != b'base':
                    mixed.append((point.id, 'baseline'))
                for slot in range(4):
                    left = restored.get('pair-left-%d' % slot)
                    right = restored.get('pair-right-%d' % slot)
                    if left != right:
                        mixed.append((point.id, slot, left, right))
            finally:
                restored.close()
                shutil.rmtree(restored_dir, ignore_errors=True)
        check('every point sees whole transactions only', not mixed,
              detail=str(mixed[:3]))
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_crashed_backup_is_invisible():
    print('test: a killed backup publishes nothing; earlier points survive')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        cache.set('stable', b'old-value')
        first = cache.backup_full(backup_dir)
        cache.set('later', os.urandom(3 * MIB))
        cache.close()

        for phase in ('after_snapshot', 'partial_blob', 'before_manifest'):
            proc = run_worker(('crash', phase), cache_dir, backup_dir,
                              expect=None)
            check('crash at %s really killed the process' % phase,
                  proc.returncode in (137, -9), detail=str(proc.returncode))
            points = fanout_txn.list_backups(backup_dir)
            check('crash at %s publishes no new point' % phase,
                  points == [first.id], detail=str(points))
            # The earlier point must still restore to its exact view.
            restored_dir = os.path.join(root, 'restore-%s' % phase)
            fanout_txn.restore_backup(backup_dir, restored_dir,
                                      point=first.id)
            restored = reopen(restored_dir)
            check('earlier point intact after crash at %s' % phase,
                  restored.get('stable') == b'old-value'
                  and restored.get('later') is None
                  and len(restored) == 1)
            restored.close()
            shutil.rmtree(restored_dir, ignore_errors=True)
            # Clean up the killed process's private staging directory.
            staging = os.path.join(cache_dir, 'fanout-txn', 'backup-staging')
            if os.path.isdir(staging):
                for name in os.listdir(staging):
                    shutil.rmtree(os.path.join(staging, name),
                                  ignore_errors=True)

        # A fresh backup succeeds afterwards and includes the newer data.
        cache = reopen(cache_dir)
        second = cache.backup_incremental(backup_dir)
        check('backup succeeds after earlier crashes',
              cache.list_backups(backup_dir) == [first.id, second.id])
        cache.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _kill_txn_worker_at(cache_dir, checkpoint):
    """Run crash_worker's cross-shard transaction and SIGKILL it at a
    durable checkpoint (between two shard commits)."""
    status_file = os.path.join(cache_dir, 'status.log')
    if os.path.exists(status_file):
        os.remove(status_file)
    crash = os.path.join(HERE, 'crash_worker.py')
    env = dict(worker_env(cache_dir, None))
    env['TXN_CACHE_DIR'] = cache_dir
    env['TXN_STATUS_FILE'] = status_file
    env['TXN_HOLD_AT'] = checkpoint
    env['TXN_HOLD_SECONDS'] = '20'
    proc = subprocess.Popen([PYTHON, '-I', crash, 'txn'], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if os.path.exists(status_file):
            with open(status_file, encoding='utf-8') as reader:
                if any(line.startswith(checkpoint)
                       for line in reader.read().splitlines()):
                    break
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError('crash worker exited early: %r %r'
                                 % (out, err))
        time.sleep(0.005)
    else:
        proc.kill()
        raise AssertionError('checkpoint %r never reached' % checkpoint)
    proc.kill()
    proc.wait(timeout=10)


def test_backup_after_crashed_source_transaction():
    print('test: backup preserves every confirmed commit after a crash '
          'in the source cache')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        with cache.transact() as txn:
            txn.set('confirmed-1', b'c1')
            txn.set('confirmed-2', b'c2')
        cache.set('confirmed-3', b'c3')
        cache.close()

        # A process dies while applying a committed cross-shard transaction:
        # the journal holds a committed row and only a prefix of the shards
        # has been written.  ("base-1"/"base-2" are written first by the
        # worker's baseline mode.)
        crash = os.path.join(HERE, 'crash_worker.py')
        env = dict(worker_env(cache_dir, None))
        env['TXN_CACHE_DIR'] = cache_dir
        env['TXN_SHARDS'] = '8'
        subprocess.run([PYTHON, '-I', crash, 'baseline'], env=env, check=True,
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        _kill_txn_worker_at(cache_dir, 'shard_committed:0:0:')

        # Opening the cache for the backup replays the committed transaction
        # to completion before the snapshot is taken.
        cache = reopen(cache_dir)
        point = cache.backup_incremental(backup_dir)
        confirmed = {
            'confirmed-1': b'c1',
            'confirmed-2': b'c2',
            'confirmed-3': b'c3',
            'base-1': 'base-value-1',
        }
        check('confirmed transactions present in the live cache',
              all(cache.get(k) == v for k, v in confirmed.items()),
              detail=str({k: cache.get(k) for k in confirmed}))
        cache.close()

        restored_dir = os.path.join(root, 'restore')
        fanout_txn.restore_backup(backup_dir, restored_dir, point=point.id)
        restored = reopen(restored_dir)
        check('backup keeps all confirmed transactions',
              all(restored.get(k) == v for k, v in confirmed.items()),
              detail=str({k: restored.get(k) for k in confirmed}))
        tiles = [restored.get(k) for k in
                 ('tile-aaa', 'tile-bbb', 'tile-ccc', 'tile-ddd')]
        check('crashed transaction is fully in or fully out',
              tiles == [None] * 4
              or tiles == ['committed-value'] * 4,
              detail=str(tiles))
        restored.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_restore_rejects_nonempty_without_overwrite():
    print('test: restore refuses a non-empty destination without overwrite')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    backup_dir = os.path.join(root, 'backup')
    try:
        cache = reopen(cache_dir)
        cache.set('a', b'1')
        point = cache.backup_full(backup_dir)
        cache.close()

        target = os.path.join(root, 'target')
        fanout_txn.restore_backup(backup_dir, target, point=point.id)
        blocked = False
        try:
            fanout_txn.restore_backup(backup_dir, target, point=point.id)
        except fanout_txn.BackupTargetError:
            blocked = True
        check('non-empty destination rejected', blocked)
        fanout_txn.restore_backup(backup_dir, target, point=point.id,
                                  overwrite=True)
        restored = reopen(target)
        check('overwrite restore works', restored.get('a') == b'1')
        restored.close()
        missing = False
        try:
            fanout_txn.restore_backup(backup_dir, os.path.join(root, 'r2'),
                                      point='no-such-point')
        except fanout_txn.BackupNotFoundError:
            missing = True
        check('unknown point id rejected', missing)
    finally:
        shutil.rmtree(root, ignore_errors=True)


def test_backup_from_inside_transaction_rejected():
    print('test: backup from inside an open transaction is rejected')
    root = new_dir()
    cache_dir = os.path.join(root, 'cache')
    try:
        cache = reopen(cache_dir)
        rejected = False
        try:
            with cache.transact():
                cache.backup_full(os.path.join(root, 'backup'))
        except fanout_txn.BackupBusyError:
            rejected = True
        check('backup inside transaction rejected', rejected)
        cache.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)


def main():
    print('Python %s, fanout_txn at %s\n' % (sys.version.split()[0],
                                             FANOUT_TXN_HOME))
    test_space_budget_and_points()
    test_deleted_key_and_latest_default()
    test_overlapping_backups_keep_their_own_view()
    test_writers_never_split_a_transaction()
    test_crashed_backup_is_invisible()
    test_backup_after_crashed_source_transaction()
    test_restore_rejects_nonempty_without_overwrite()
    test_backup_from_inside_transaction_rejected()

    print('\n%d checks passed' % PASS)
    if FAILURES:
        print('%d FAILED:' % len(FAILURES))
        for name, detail in FAILURES:
            print(' - %s %s' % (name, detail))
        raise SystemExit(1)
    print('ALL TESTS PASSED')


if __name__ == '__main__':
    main()
