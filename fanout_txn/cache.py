"""Transactional wrapper around :class:`diskcache.FanoutCache`.

Recovery protocol
-----------------
Every cross-shard transaction goes through these durable steps, all of them
executed while holding the global :class:`~fanout_txn.lock.ProcessLock`:

1. A ``pending`` row plus the complete list of intended operations is
   written to the coordinator journal and fsynced. Nothing has touched the
   shards yet.
2. The caller's transaction body runs; its writes are only buffered.
3. On success the journal row is durably flipped to ``committed``.
4. The buffered operations are applied to the shards, one shard at a time,
   each inside that shard's own SQLite transaction (durable per shard).
5. The journal row is deleted.

If the process is killed:

* before step 3: the row is still ``pending``. Recovery deletes it; the
  cache keeps its pre-transaction state. The caller could never have
  observed success.
* during/after step 4: the row is ``committed``. Recovery replays the
  recorded operations. Replay is idempotent (``set`` overwrites, ``delete``
  ignores missing keys), so re-applying the already finished prefix is
  harmless and the unfinished prefix is completed. The cache ends in the
  full post-transaction state.

Because every mutating operation takes the same cross-process lock, a
recovered transaction can never undo writes made by a later, successful
concurrent transaction: recovery always finishes before new writes start.
"""

import pickle
import threading
import time

import diskcache

from .coordinator import (
    COMMITTED,
    OP_DELETE,
    OP_SET,
    PENDING,
    TransactionCoordinator,
)
from .lock import ProcessLock


# One-byte type tags used inside the journal so that raw ``bytes`` payloads
# can never be confused with pickle payloads during replay.
_TAG_PICKLE = b'P'
_TAG_RAW_BYTES = b'B'


def _tag_pickle(blob):
    return _TAG_PICKLE + blob


def _tag_raw(blob):
    return _TAG_RAW_BYTES + blob


def _untag(blob):
    return blob[0:1], blob[1:]


class Transaction:
    """Handle yielded by :meth:`TransactionalFanoutCache.transact`.

    Writes issued through the handle are buffered and only applied when the
    ``with`` block exits without an exception. Reads are served directly
    from the underlying cache (they observe the durable state of committed
    transactions; buffered writes are not visible until commit).
    """

    def __init__(self, cache, txn_id):
        self._cache = cache
        self._txn_id = txn_id
        # list of (kind, key, value, expire, tag)
        self._ops = []

    @property
    def txn_id(self):
        """Coordinator journal id of this transaction."""
        return self._txn_id

    # ------------------------------------------------------------- read paths
    def get(self, key, default=None, read=False, expire_time=False, tag=False,
            retry=True):
        """Read ``key`` straight from the durable cache (no buffered writes)."""
        return self._cache._fanout.get(
            key, default=default, read=read, expire_time=expire_time,
            tag=tag, retry=retry,
        )

    def __getitem__(self, key):
        return self._cache._fanout[key]

    def __contains__(self, key):
        return key in self._cache._fanout

    def read(self, key):
        """Return a binary file handle for ``key``."""
        return self._cache._fanout.read(key)

    # ------------------------------------------------------------ write paths
    def set(self, key, value, expire=None, tag=None):
        """Buffer a ``set`` operation for commit.

        :param key: cache key
        :param value: any picklable value (or raw ``bytes``)
        :param float expire: seconds until the key expires; the absolute
            expiry time is captured now, so a delayed crash/replay never
            shortens or extends the requested lifetime
        :param tag: optional tag (pickled into the journal)
        """
        self._ops.append(('set', key, value, expire, tag))
        return True

    def __setitem__(self, key, value):
        self.set(key, value)

    def delete(self, key):
        """Buffer a ``delete`` operation for commit."""
        self._ops.append(('delete', key, None, None, None))
        return True

    def __delitem__(self, key):
        self.delete(key)

    # ------------------------------------------------------------------ commit
    def _commit(self):
        """Apply the buffered operations durably (lock already held)."""
        self._cache._commit_transaction(self)


class TransactionalFanoutCache:
    """FanoutCache wrapper with recoverable cross-shard transactions."""

    def __init__(self, directory, shards=8, timeout=0.010,
                 disk=diskcache.Disk, lock_timeout=60.0, **settings):
        """
        :param str directory: cache directory (same layout as FanoutCache)
        :param int shards: number of FanoutCache shards
        :param float timeout: per-shard SQLite timeout
        :param disk: :class:`diskcache.Disk` subclass for serialization
        :param float lock_timeout: default wait for the global write lock
        :param settings: extra diskcache Cache settings
        """
        self._fanout = diskcache.FanoutCache(
            directory=directory, shards=shards, timeout=timeout,
            disk=disk, **settings
        )
        self._coordinator = TransactionCoordinator(self._fanout.directory)
        self._lock = ProcessLock(
            self._coordinator.lock_path, timeout=lock_timeout
        )
        self._thread_local = threading.local()
        # Test-only crash hooks. Mapping keys:
        #   journal_pending   - after the intent journal is durable
        #   journal_committed - after the committed flag is durable
        #   shard_committed   - after each shard apply commit; receives
        #                       (shard_index, apply_ordinal, shard_count)
        #   journal_discarded - after a failed transaction is discarded
        self.crash_hooks = {}
        # Recover transactions interrupted by a previous process. Recovery
        # also runs under the lock before every new transaction and every
        # single-key write, so a cache opened only for reads stays cheap.
        with self._lock:
            self._recover()

    # ------------------------------------------------------------- properties
    @property
    def directory(self):
        """Cache directory."""
        return self._fanout.directory

    @property
    def fanout(self):
        """The wrapped :class:`diskcache.FanoutCache`."""
        return self._fanout

    @property
    def coordinator(self):
        """The underlying :class:`TransactionCoordinator`."""
        return self._coordinator

    def shard_index(self, key):
        """Return the shard number that ``key`` is routed to.

        Uses the same portable :class:`diskcache.Disk` hash as FanoutCache,
        which is based on ``zlib.adler32`` and therefore stable across
        processes (unlike Python's randomized built-in ``hash``).
        """
        return self._fanout._hash(key) % self._fanout._count

    # --------------------------------------------------------------- recovery
    def _recover(self):
        """Resolve all journal rows left by a crashed process.

        Must be called with the global lock held.
        """
        for txn_id, state in self._coordinator.unfinished():
            if state == PENDING:
                # The commit decision was never made durable: roll forward
                # to the pre-transaction state by dropping the intent. No
                # shard write can have occurred after a durable COMMITTED
                # marker, and operations before such a marker are only the
                # (invisible) journal writes.
                self._coordinator.discard(txn_id)
            else:
                assert state == COMMITTED
                self._replay(txn_id)
                self._coordinator.discard(txn_id)

    def _replay(self, txn_id):
        """Re-apply every operation of a committed transaction."""
        rows = self._coordinator.operations(txn_id)
        by_shard = {}
        for row in rows:
            _seq, shard, kind, key_blob, value_blob, tag_blob, expire_at = row
            by_shard.setdefault(shard, []).append(
                (kind, bytes(key_blob),
                 None if value_blob is None else bytes(value_blob),
                 None if tag_blob is None else bytes(tag_blob),
                 expire_at)
            )
        for shard in sorted(by_shard):
            self._apply_to_shard(shard, by_shard[shard], retry_forever=True)

    # ------------------------------------------------------------ application
    def _serialize_key(self, key):
        disk = self._fanout._shards[0].disk
        if isinstance(key, (bytes, bytearray, memoryview)):
            # Raw bytes key: disk.put would wrap it in sqlite3.Binary as-is.
            return _tag_raw(bytes(key))
        db_key, _raw = disk.put(key)
        # str/int/float db_keys and pickled complex keys are all stored as
        # pickle payloads so replay reconstructs an identical object.
        return _tag_pickle(
            pickle.dumps(db_key, protocol=disk.pickle_protocol)
        )

    @staticmethod
    def _deserialize_key(key_blob):
        marker, payload = _untag(key_blob)
        if marker == _TAG_RAW_BYTES:
            return payload
        return pickle.loads(payload)

    def _build_records(self, txn):
        """Turn buffered operations into per-shard journal records."""
        disk = self._fanout._shards[0].disk
        records = []  # (seq, shard, kind, key_blob, value_blob, tag_blob, exp)
        now = time.time()
        for seq, (kind_name, key, value, expire, tag) in enumerate(txn._ops):
            shard = self.shard_index(key)
            key_blob = self._serialize_key(key)
            expire_at = None if expire is None else now + expire
            if kind_name == 'set':
                kind = OP_SET
                if isinstance(value, (bytes, bytearray, memoryview)):
                    value_blob = _tag_raw(bytes(value))
                else:
                    value_blob = _tag_pickle(
                        pickle.dumps(value, protocol=disk.pickle_protocol)
                    )
            else:
                kind = OP_DELETE
                value_blob = None
            tag_blob = None if tag is None else pickle.dumps(
                tag, protocol=disk.pickle_protocol
            )
            records.append(
                (seq, shard, kind, key_blob, value_blob, tag_blob, expire_at)
            )
        return records

    def _apply_to_shard(self, shard_index, ops, retry_forever=False):
        """Apply a list of journal records to one shard durably."""
        shard = self._fanout._shards[shard_index]
        attempts = 0
        while True:
            try:
                with shard.transact(retry=True):
                    for kind, key_blob, value_blob, tag_blob, expire_at in ops:
                        key = self._deserialize_key(key_blob)
                        if kind == OP_SET:
                            marker, payload = _untag(value_blob)
                            if marker == _TAG_RAW_BYTES:
                                value = payload
                            else:
                                value = pickle.loads(payload)
                            tag = None if tag_blob is None \
                                else pickle.loads(tag_blob)
                            if expire_at is None:
                                expire = None
                            else:
                                # Re-express the absolute deadline captured at
                                # transaction time as a relative TTL.
                                expire = max(0.0, expire_at - time.time())
                            shard.set(
                                key, value, expire=expire, tag=tag,
                                retry=True,
                            )
                        else:
                            shard.delete(key, retry=True)
                return
            except diskcache.core.Timeout:
                attempts += 1
                if not retry_forever and attempts >= 100:
                    raise
                time.sleep(0.01)

    def _commit_transaction(self, txn):
        """Durable commit path. Caller holds the global lock.

        Recovery already ran in the transaction's ``__enter__`` while the
        same lock was held, so the only journal row present is this
        transaction's own ``pending`` row.
        """
        records = self._build_records(txn)
        if not records:
            self._coordinator.discard_if_pending(txn.txn_id)
            return

        # 1. Durable intent (all operations, still pending).
        self._coordinator.begin_op_batch()
        try:
            for record in records:
                self._coordinator.add_op(txn.txn_id, *record)
            self._coordinator.finish_op_batch()
        except BaseException:
            self._coordinator.rollback_op_batch()
            raise
        self._fire_hook('journal_pending')

        # 2. Durable commit decision.
        self._coordinator.mark_committed(txn.txn_id)
        self._fire_hook('journal_committed')

        # 3. Apply per shard; each shard commit is independently durable.
        by_shard = {}
        for record in records:
            _seq, shard, kind, key_blob, value_blob, tag_blob, expire_at = record
            by_shard.setdefault(shard, []).append(
                (kind, key_blob, value_blob, tag_blob, expire_at)
            )
        total = len(by_shard)
        for index, shard in enumerate(sorted(by_shard)):
            self._apply_to_shard(shard, by_shard[shard])
            # Hook receives (shard number, 0-based apply ordinal, total).
            self._fire_hook('shard_committed', shard, index, total)

        # 4. Journal no longer needed.
        self._coordinator.discard(txn.txn_id)

    def _fire_hook(self, name, *args):
        hook = self.crash_hooks.get(name)
        if hook is not None:
            hook(*args)

    # ------------------------------------------------------------- backups
    def backup_full(self, backup_dir):
        """Create a full backup point of this cache in ``backup_dir``.

        See :func:`fanout_txn.backup.backup_full`.
        """
        from .backup import backup_full
        return backup_full(self, backup_dir)

    def backup_incremental(self, backup_dir, base=None):
        """Create an incremental backup point in ``backup_dir``.

        See :func:`fanout_txn.backup.backup_incremental`.
        """
        from .backup import backup_incremental
        return backup_incremental(self, backup_dir, base=base)

    def list_backups(self, backup_dir):
        """Return completed backup point ids, oldest first."""
        from .backup import list_backups
        return list_backups(backup_dir)

    @staticmethod
    def restore_backup(backup_dir, destination, point=None, overwrite=False,
                       shards=None):
        """Rebuild ``destination`` from a completed backup point.

        See :func:`fanout_txn.backup.restore_backup`.
        """
        from .backup import restore_backup
        return restore_backup(
            backup_dir, destination, point=point, overwrite=overwrite,
            shards=shards,
        )

    # ---------------------------------------------------------- public writes
    def transact(self):
        """Context manager for a recoverable cross-shard transaction.

        Nested ``with`` blocks join the outermost transaction of the
        thread; only the outermost block commits or rolls back.

        On exception, no buffered write is applied and the durable intent
        is discarded. On clean exit, either every buffered write becomes
        visible after reopening, or none does.
        """
        return _TransactionContext(self)

    def set(self, key, value, expire=None, tag=None, retry=True):
        """Single-key ``set``; remains available outside transactions.

        Single-key writes take the global lock so they can never race with
        recovery of a crashed cross-shard transaction.
        """
        local = self._thread_local
        txn = getattr(local, 'txn', None)
        if txn is not None:
            return txn.set(key, value, expire=expire, tag=tag)
        with self._lock:
            self._recover()
            return self._fanout.set(
                key, value, expire=expire, tag=tag, retry=retry
            )

    def __setitem__(self, key, value):
        self.set(key, value)

    def delete(self, key, retry=True):
        """Single-key ``delete``; remains available outside transactions."""
        local = self._thread_local
        txn = getattr(local, 'txn', None)
        if txn is not None:
            return txn.delete(key)
        with self._lock:
            self._recover()
            return self._fanout.delete(key, retry=retry)

    def __delitem__(self, key):
        self.delete(key)

    # ----------------------------------------------------------- read passthru
    def get(self, key, default=None, read=False, expire_time=False, tag=False,
            retry=False):
        """Read-through to the wrapped FanoutCache."""
        return self._fanout.get(
            key, default=default, read=read, expire_time=expire_time,
            tag=tag, retry=retry,
        )

    def __getitem__(self, key):
        return self._fanout[key]

    def __contains__(self, key):
        return key in self._fanout

    def read(self, key):
        return self._fanout.read(key)

    def __len__(self):
        return len(self._fanout)

    def __iter__(self):
        return iter(self._fanout)

    def close(self):
        """Close coordinator and shard connections."""
        self._coordinator.close()
        self._fanout.close()
        self._lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


class _TransactionContext:
    """Context-manager machinery for :meth:`TransactionalFanoutCache.transact`."""

    def __init__(self, cache):
        self._cache = cache
        self._owner = False
        self._txn = None

    def __enter__(self):
        local = self._cache._thread_local
        existing = getattr(local, 'txn', None)
        if existing is not None:
            # Nested transaction: join the outer one.
            self._txn = existing
            return self._txn
        self._cache._lock.acquire()
        try:
            # Finish work of a process that died while holding the lock.
            # This must happen *before* creating our own pending row,
            # otherwise recovery would treat our row as a crashed
            # transaction's leftover and discard it.
            self._cache._recover()
            txn_id = self._cache._coordinator.begin_txn()
            self._txn = Transaction(self._cache, txn_id)
            local.txn = self._txn
            self._owner = True
            return self._txn
        except BaseException:
            local.txn = None
            self._cache._lock.release()
            raise

    def __exit__(self, exc_type, exc, tb):
        if not self._owner:
            return False
        local = self._cache._thread_local
        local.txn = None
        try:
            if exc_type is None:
                try:
                    self._txn._commit()
                except BaseException:
                    # Commit-time infrastructure failure. A still-pending
                    # intent is safely removed (nothing was applied and the
                    # caller gets the exception). Once the committed marker
                    # is durable the row must survive: re-raise so the
                    # caller cannot mistake this for success, and the next
                    # open (or the next write) replays it to completion.
                    if not self._safe_discard_if_pending(self._txn.txn_id):
                        raise
            else:
                # Caller failure: nothing was applied; drop the intent so
                # reopening shows the full pre-transaction state.
                self._safe_discard_if_pending(self._txn.txn_id)
                self._cache._fire_hook('journal_discarded')
        finally:
            self._cache._lock.release()
        return False

    def _safe_discard_if_pending(self, txn_id):
        try:
            return self._cache._coordinator.discard_if_pending(txn_id)
        except Exception:
            # Recovery on the next open will handle the leftover row.
            return False
