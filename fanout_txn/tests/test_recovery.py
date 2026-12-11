"""Reproducible crash/recovery tests for recoverable cross-shard transactions.

Run directly (no third-party test framework needed)::

    python3 -I fanout_txn/tests/test_recovery.py

Every scenario really kills a worker process with SIGKILL at a durable
checkpoint, reopens the cache in a fresh process, and asserts the reopened
state is either the complete pre-transaction state or the complete
post-transaction state -- never a mixture.
"""

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
FANOUT_TXN_HOME = os.path.dirname(HERE)              # .../fanout_txn's parent
DISKCACHE_HOME = os.path.dirname(FANOUT_TXN_HOME)    # /workspace
WORKER = os.path.join(HERE, 'crash_worker.py')
PYTHON = sys.executable

sys.path.insert(0, FANOUT_TXN_HOME)
sys.path.insert(0, DISKCACHE_HOME)

import fanout_txn  # noqa: E402
from fanout_txn.coordinator import PENDING  # noqa: E402

PASS = 0
FAILURES = []


def check(name, condition, detail=''):
    global PASS
    if condition:
        PASS += 1
        print('  ok   %s' % name)
    else:
        FAILURES.append((name, detail))
        print('  FAIL %s %s' % (name, detail))


def fresh_cache_dir():
    path = tempfile.mkdtemp(prefix='txncache-')
    # Use a dedicated subdirectory so removal is unambiguous.
    shutil.rmtree(path)
    return path


def worker_env(cache_dir, status_file=None, self_crash=None, hold_at=None):
    env = dict(os.environ)
    env['FANOUT_TXN_HOME'] = FANOUT_TXN_HOME
    env['DISKCACHE_HOME'] = DISKCACHE_HOME
    env['TXN_CACHE_DIR'] = cache_dir
    env['TXN_SHARDS'] = '8'
    if status_file is not None:
        env['TXN_STATUS_FILE'] = status_file
    if self_crash is not None:
        env['TXN_SELF_CRASH'] = self_crash
    if hold_at is not None:
        env['TXN_HOLD_AT'] = hold_at
        env['TXN_HOLD_SECONDS'] = '15'
    return env


def run_worker(mode, cache_dir, status_file=None, self_crash=None,
               expect_exit=0):
    env = worker_env(cache_dir, status_file, self_crash)
    proc = subprocess.run(
        [PYTHON, '-I', WORKER, mode], env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if expect_exit is not None and proc.returncode != expect_exit:
        raise AssertionError(
            'worker %s exited %s\nstdout=%r\nstderr=%r'
            % (mode, proc.returncode, proc.stdout, proc.stderr)
        )
    return proc


def kill_worker_at(cache_dir, checkpoint):
    """Run the txn worker and SIGKILL it once it reaches ``checkpoint``.

    ``checkpoint`` may be an exact line or a prefix (e.g.
    ``shard_committed:0:0:`` matches the first shard commit regardless of
    the total shard count).
    """
    status_file = os.path.join(cache_dir, 'status.log')
    if os.path.exists(status_file):
        os.remove(status_file)
    env = worker_env(cache_dir, status_file, hold_at=checkpoint.rstrip(':'))
    proc = subprocess.Popen(
        [PYTHON, '-I', WORKER, 'txn'], env=env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    deadline = time.monotonic() + 30

    def reached(lines):
        if checkpoint.endswith(':'):
            prefix = checkpoint
            return any(line.startswith(prefix) for line in lines)
        return checkpoint in lines

    while time.monotonic() < deadline:
        if os.path.exists(status_file):
            with open(status_file, encoding='utf-8') as fh:
                lines = fh.read().splitlines()
            if reached(lines):
                break
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError(
                'worker exited before checkpoint %r (rc=%s)\n%r\n%r'
                % (checkpoint, proc.returncode, out, err)
            )
        time.sleep(0.005)
    else:
        proc.kill()
        raise AssertionError('checkpoint %r never reached' % checkpoint)
    # The hard kill happens while the worker is held at the checkpoint,
    # i.e. strictly between two durable shard commits for shard checkpoints.
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)
    check('worker was SIGKILLed (rc=-9)', proc.returncode == -9,
          'rc=%s' % proc.returncode)


# --------------------------------------------------------------------- states
def snapshot(cache_dir):
    """Reopen the cache (triggering recovery) and snapshot relevant state."""
    cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
    try:
        state = {
            'base-1': cache.get('base-1'),
            'base-2': cache.get('base-2', default='<missing>'),
            'tiles': [cache.get(k, default='<missing>')
                      for k in ('tile-aaa', 'tile-bbb', 'tile-ccc',
                                'tile-ddd')],
            'other': cache.get('other-txn-key', default='<missing>'),
            'ghost': cache.get('should-never-exist', default='<missing>'),
            'journal': cache.coordinator.unfinished(),
        }
    finally:
        cache.close()
    return state


PRE_STATE = {
    'base-1': 'base-value-1',
    'base-2': 'base-value-2',
    'tiles': ['<missing>'] * 4,
}

POST_STATE = {
    'base-1': 'base-value-1',
    'base-2': '<missing>',
    'tiles': ['committed-value'] * 4,
}


def assert_clean_journal(state):
    check('coordinator journal empty after recovery',
          state['journal'] == [], detail=str(state['journal']))


def assert_terminal_state(state, label):
    pre = (state['base-1'] == PRE_STATE['base-1']
           and state['base-2'] == PRE_STATE['base-2']
           and state['tiles'] == PRE_STATE['tiles'])
    post = (state['base-1'] == POST_STATE['base-1']
            and state['base-2'] == POST_STATE['base-2']
            and state['tiles'] == POST_STATE['tiles'])
    check('%s: state is exactly pre- or exactly post-transaction' % label,
          pre or post, detail=str(state))
    check('%s: no mixed tile state' % label,
          all(t == '<missing>' for t in state['tiles'])
          or all(t == 'committed-value' for t in state['tiles']),
          detail=str(state['tiles']))
    return 'post' if post else 'pre'


# ----------------------------------------------------------------- test cases
def test_keys_span_multiple_shards():
    print('test: transaction keys span at least two shards')
    cache_dir = fresh_cache_dir()
    try:
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            indexes = {cache.shard_index(k) for k in
                       ('tile-aaa', 'tile-bbb', 'tile-ccc', 'tile-ddd')}
            check('>= 2 distinct shards touched', len(indexes) >= 2,
                  detail=str(indexes))
        finally:
            cache.close()
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_successful_commit_survives_reopen():
    print('test: clean commit visible after reopen, journal removed')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        run_worker('txn', cache_dir)
        state = snapshot(cache_dir)
        check('post-transaction state present',
              state['base-2'] == '<missing>'
              and state['tiles'] == POST_STATE['tiles'],
              detail=str(state))
        assert_clean_journal(state)
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_crash_between_shard_commits(checkpoint, label):
    print('test: SIGKILL at %s' % label)
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        kill_worker_at(cache_dir, checkpoint)
        state = snapshot(cache_dir)  # reopen + recovery in a new process
        outcome = assert_terminal_state(state, label)
        assert_clean_journal(state)
        print('       recovered as %s-transaction state' % outcome)
        # Cache must remain fully usable after recovery.
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            cache.set('post-recovery-key', {'n': [1, 2, 3]}, tag='t')
            with cache.transact() as txn:
                txn.set('pr-a', 1)
                txn.set('pr-b', 2)
            check('post-recovery writes readable',
                  cache.get('post-recovery-key') == {'n': [1, 2, 3]}
                  and cache.get('pr-a') == 1 and cache.get('pr-b') == 2)
        finally:
            cache.close()
        state2 = snapshot(cache_dir)
        check('post-recovery journal empty', state2['journal'] == [])
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_crash_before_commit_decision():
    print('test: SIGKILL after durable intent, before commit decision')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        kill_worker_at(cache_dir, 'journal_pending')
        state = snapshot(cache_dir)
        check('pending txn rolled back to pre-state',
              state['base-2'] == 'base-value-2'
              and state['tiles'] == ['<missing>'] * 4,
              detail=str(state))
        assert_clean_journal(state)
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_self_crash_after_commit_marker():
    print('test: hard exit after committed marker, before any shard apply')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        proc = run_worker('txn', cache_dir, self_crash='journal_committed',
                          expect_exit=137)
        check('worker hard-exited', proc.returncode == 137)
        state = snapshot(cache_dir)
        check('committed txn rolled forward to full post-state',
              state['tiles'] == ['committed-value'] * 4
              and state['base-2'] == '<missing>', detail=str(state))
        assert_clean_journal(state)
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_concurrent_transaction_not_rolled_back():
    print('test: a confirmed concurrent transaction survives recovery')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        # The "other" transaction completes and is acknowledged first.
        run_worker('concurrent', cache_dir)
        # Then the big transaction is killed mid-commit.
        kill_worker_at(cache_dir, 'shard_committed:2:1:')
        state = snapshot(cache_dir)
        outcome = assert_terminal_state(state, 'concurrent')
        check('other transaction still present (not rolled back/merged)',
              state['other'] == 'other-txn-value', detail=str(state))
        # Independently verify the other key's tag survives.
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            value, tag = cache.get('other-txn-key', default='<missing>',
                                   tag=True, retry=True)
            check('other key tag intact', value == 'other-txn-value'
                  and tag == 'other', detail=str((value, tag)))
        finally:
            cache.close()
        assert_clean_journal(state)
        print('       crashed txn recovered as %s-state; other txn intact'
              % outcome)
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_caller_failure_leaves_nothing():
    print('test: exception in transaction body leaves no partial writes')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        run_worker('fail_body', cache_dir)
        state = snapshot(cache_dir)
        check('buffered write never applied',
              state['ghost'] == '<missing>', detail=str(state))
        check('baseline untouched',
              state['base-1'] == 'base-value-1'
              and state['base-2'] == 'base-value-2', detail=str(state))
        assert_clean_journal(state)
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_single_key_and_plain_cache_behavior():
    print('test: single-key ops, int/bytes keys, tags and expiry')
    cache_dir = fresh_cache_dir()
    try:
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            cache.set(42, 'int-key-value')
            cache.set(b'bytes-key', b'raw-bytes-value', tag='b')
            check('int key roundtrip', cache[42] == 'int-key-value')
            check('bytes key/value roundtrip',
                  cache[b'bytes-key'] == b'raw-bytes-value')
            check('contains/delete', b'bytes-key' in cache
                  and cache.delete(b'bytes-key')
                  and b'bytes-key' not in cache)
            cache.set('expiring', 'x', expire=0.2)
            check('expiry works', cache.get('expiring') == 'x')
            time.sleep(0.35)
            check('expired key gone', cache.get('expiring') is None)
            with cache.transact() as txn:
                txn.set('t1', {'k': [1, 2]}, tag='g')
                txn.set(7, 'seven')
                txn.delete(42)
            check('multi-type transaction',
                  cache.get('t1') == {'k': [1, 2]} and cache[7] == 'seven'
                  and cache.get(42) is None)
            _, tag = cache.get('t1', tag=True, retry=True)
            check('tag roundtrip in transaction', tag == 'g')
        finally:
            cache.close()
        # Reopen: everything persists, no journal leftovers.
        state = snapshot(cache_dir)
        check('journal empty after normal usage', state['journal'] == [])
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            check('values survive reopen',
                  cache.get('t1') == {'k': [1, 2]} and cache[7] == 'seven')
        finally:
            cache.close()
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_nested_transactions():
    print('test: nested transact blocks commit as one unit')
    cache_dir = fresh_cache_dir()
    try:
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            with cache.transact() as outer:
                outer.set('outer-1', 1)
                with cache.transact() as inner:
                    inner.set('inner-1', 2)
                check('inner write buffered (not visible yet)',
                      cache.get('inner-1') is None)
            check('both applied on outer commit',
                  cache.get('outer-1') == 1 and cache.get('inner-1') == 2)
            try:
                with cache.transact():
                    with cache.transact() as inner:
                        inner.set('rolled-back', 9)
                    raise RuntimeError('outer abort')
            except RuntimeError:
                pass
            check('nested abort rolls back whole unit',
                  cache.get('rolled-back') is None)
        finally:
            cache.close()
        state = snapshot(cache_dir)
        check('journal empty', state['journal'] == [])
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_threads_and_lock_reentrancy():
    print('test: concurrent in-process threads keep cache consistent')
    import threading
    cache_dir = fresh_cache_dir()
    try:
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        errors = []

        def worker(n):
            try:
                for i in range(20):
                    with cache.transact() as txn:
                        txn.set('thread-%d-%d' % (n, i), n * 1000 + i)
                        txn.set('counter-%d' % n, i)
            except BaseException as exc:  # pragma: no cover - failure path
                errors.append(exc)

        try:
            threads = [threading.Thread(target=worker, args=(n,))
                       for n in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            check('no thread errors', not errors, detail=str(errors))
            ok = all(cache.get('thread-%d-%d' % (n, i)) == n * 1000 + i
                     for n in range(4) for i in range(20))
            check('all 80 threaded transactions visible', ok)
        finally:
            cache.close()
        state = snapshot(cache_dir)
        check('journal empty after thread run', state['journal'] == [])
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_repeated_crash_recovery_cycle():
    print('test: repeated kill/reopen cycles always end in a clean state')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        checkpoints = ('journal_pending', 'journal_committed',
                       'shard_committed:0:0:', 'shard_committed:2:1:',
                       'shard_committed:5:3:')
        for cp in checkpoints:
            if cp == 'journal_committed':
                run_worker('txn', cache_dir, self_crash=cp, expect_exit=137)
            else:
                kill_worker_at(cache_dir, cp)
            state = snapshot(cache_dir)
            assert_terminal_state(state, 'cycle:%s' % cp)
            check('cycle %s leaves empty journal' % cp,
                  state['journal'] == [])
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_multiprocess_concurrency_with_crash():
    print('test: multiple processes transact concurrently; one is SIGKILLed')
    stress_worker = os.path.join(HERE, 'stress_worker.py')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        env_base = worker_env(cache_dir)
        procs = []
        for wid in range(4):
            env = dict(env_base)
            env['STRESS_WORKER_ID'] = str(wid)
            env['STRESS_ITERATIONS'] = '15'
            procs.append(subprocess.Popen(
                [PYTHON, '-I', stress_worker], env=env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            ))
        # Meanwhile, kill a fifth worker in the middle of a cross-shard
        # transaction while the others keep running.
        kill_worker_at(cache_dir, 'shard_committed:0:0:')
        for proc in procs:
            out, err = proc.communicate(timeout=120)
            check('stress worker exit 0', proc.returncode == 0,
                  detail='rc=%s err=%r' % (proc.returncode, err))
        # Reopen in a fresh process-equivalent: recovery plus verification.
        cache = fanout_txn.TransactionalFanoutCache(cache_dir, shards=8)
        try:
            check('journal empty after concurrent run + crash',
                  cache.coordinator.unfinished() == [])
            # Every confirmed generation token must still be present:
            # recovery must never have rolled back another process's
            # acknowledged transaction.
            missing = []
            for wid in range(4):
                for i in range(15):
                    token = 'w%d-g%d' % (wid, i)
                    if cache.get('confirm-w%d-g%d' % (wid, i)) != token:
                        missing.append(token)
            check('all 60 confirmed concurrent transactions intact',
                  not missing, detail=str(missing[:5]))
            # Pair invariant: left/right keys of the same logical slot may
            # only ever hold one generation each (no mixed pair), and both
            # sides must agree.
            mixed = []
            for slot in range(4):
                left = cache.get('stress-left-%d' % slot)
                right = cache.get('stress-right-%d' % slot)
                if left != right:
                    mixed.append((slot, left, right))
            check('no cross-transaction mixing between shards',
                  not mixed, detail=str(mixed))
            # Baseline key never touched by stress workers remains intact.
            check('baseline untouched by concurrency',
                  cache.get('base-1') == 'base-value-1')
        finally:
            cache.close()
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def test_pending_rows_have_no_shard_writes():
    print('test: pending journal rows never coincide with shard writes')
    cache_dir = fresh_cache_dir()
    try:
        run_worker('baseline', cache_dir)
        kill_worker_at(cache_dir, 'journal_pending')
        # Inspect the journal BEFORE reopening/recovery in another process.
        cache = fanout_txn.TransactionalFanoutCache.__new__(
            fanout_txn.TransactionalFanoutCache
        )
        from fanout_txn.coordinator import TransactionCoordinator
        coord = TransactionCoordinator(cache_dir)
        try:
            rows = coord.unfinished()
            check('exactly one pending row', len(rows) == 1
                  and rows[0][1] == PENDING, detail=str(rows))
        finally:
            coord.close()
        state = snapshot(cache_dir)
        check('recovery discarded pending row, pre-state kept',
              state['tiles'] == ['<missing>'] * 4
              and state['base-2'] == 'base-value-2', detail=str(state))
    finally:
        shutil.rmtree(cache_dir, ignore_errors=True)


def main():
    print('Python %s, fanout_txn at %s\n' % (sys.version.split()[0],
                                             FANOUT_TXN_HOME))
    test_keys_span_multiple_shards()
    test_successful_commit_survives_reopen()
    test_crash_between_shard_commits(
        'shard_committed:0:0:', 'kill right after first shard commit')
    test_crash_between_shard_commits(
        'shard_committed:2:1:', 'kill between shard ordinal 1 and 2')
    test_crash_between_shard_commits(
        'shard_committed:5:3:', 'kill after several shard commits')
    test_crash_before_commit_decision()
    test_self_crash_after_commit_marker()
    test_concurrent_transaction_not_rolled_back()
    test_caller_failure_leaves_nothing()
    test_single_key_and_plain_cache_behavior()
    test_nested_transactions()
    test_threads_and_lock_reentrancy()
    test_multiprocess_concurrency_with_crash()
    test_repeated_crash_recovery_cycle()
    test_pending_rows_have_no_shard_writes()

    print('\n%d checks passed' % PASS)
    if FAILURES:
        print('%d FAILED:' % len(FAILURES))
        for name, detail in FAILURES:
            print(' - %s %s' % (name, detail))
        raise SystemExit(1)
    print('ALL TESTS PASSED')


if __name__ == '__main__':
    main()
