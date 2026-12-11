"""Durable transaction coordinator (write-ahead intent journal).

The coordinator is a small SQLite database, separate from every FanoutCache
shard, that records cross-shard transactions in two durable phases:

1. ``pending`` -- the full list of intended operations (shard, key, value,
   ...) has been written and fsynced. No shard has been touched yet.
2. ``committed`` -- the caller's transaction body finished successfully and
   the decision to commit has been fsynced. The per-shard application follows.

A row that never reaches ``committed`` is discarded on recovery (the caller
could never have observed success). A ``committed`` row is replayed
idempotently on recovery until every shard contains the end state, and only
then removed.

The journal database uses rollback-journal mode with ``synchronous=FULL`` so
that every phase transition survives ``kill -9`` / power loss.
"""

import os
import os.path as op
import sqlite3
import time
import uuid

COORDINATOR_DIR = 'fanout-txn'
COORDINATOR_DB = 'coordinator.db'
LOCK_FILE = 'write.lock'

# Transaction states.
PENDING = 'pending'
COMMITTED = 'committed'

# Operation kinds.
OP_SET = 0
OP_DELETE = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS txn (
    txn_id      TEXT PRIMARY KEY,
    state       TEXT NOT NULL,
    pid         INTEGER,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS txn_op (
    seq        INTEGER NOT NULL,
    txn_id     TEXT NOT NULL REFERENCES txn(txn_id),
    shard      INTEGER NOT NULL,
    kind       INTEGER NOT NULL,
    key_blob   BLOB NOT NULL,
    value_blob BLOB,
    tag_blob   BLOB,
    expire_at  REAL,
    UNIQUE(txn_id, seq)
);
CREATE INDEX IF NOT EXISTS txn_op_txn ON txn_op(txn_id);
"""


class TransactionCoordinator:
    """Owns the coordinator database connection and journal lifecycle."""

    def __init__(self, cache_directory):
        """Open (creating if needed) the coordinator database.

        :param str cache_directory: the FanoutCache directory; coordinator
            files live in its ``fanout-txn`` subdirectory
        """
        self._directory = op.join(cache_directory, COORDINATOR_DIR)
        if not op.isdir(self._directory):
            os.makedirs(self._directory, 0o755)
        self.db_path = op.join(self._directory, COORDINATOR_DB)
        self.lock_path = op.join(self._directory, LOCK_FILE)
        # isolation_level=None -> autocommit; every explicit transaction is
        # delimited by hand so that durability boundaries are obvious.
        # check_same_thread=False is safe because every coordinator access
        # is serialized by ProcessLock's in-process RLock (and by the
        # cross-process flock), mirroring how diskcache shard connections
        # are shared between threads.
        self._con = sqlite3.connect(
            self.db_path, timeout=60.0, isolation_level=None,
            check_same_thread=False,
        )
        self._con.execute('PRAGMA locking_mode=NORMAL')
        # Rollback journal (not WAL) with FULL synchronous: a COMMIT returns
        # only after the journal and database pages are fsynced.
        self._con.execute('PRAGMA journal_mode=DELETE')
        self._con.execute('PRAGMA synchronous=FULL')
        self._con.execute('PRAGMA busy_timeout=60000')
        self._con.executescript(_SCHEMA)

    # ------------------------------------------------------------------ paths
    @property
    def directory(self):
        """Directory holding coordinator files."""
        return self._directory

    # ------------------------------------------------------------- journal API
    def begin_txn(self):
        """Durably create a ``pending`` transaction; return its id."""
        txn_id = uuid.uuid4().hex
        now = time.time()
        con = self._con
        con.execute('BEGIN IMMEDIATE')
        try:
            con.execute(
                'INSERT INTO txn (txn_id, state, pid, created_at, updated_at)'
                ' VALUES (?, ?, ?, ?, ?)',
                (txn_id, PENDING, os.getpid(), now, now),
            )
            con.execute('COMMIT')
        except BaseException:
            con.execute('ROLLBACK')
            raise
        return txn_id

    def add_op(self, txn_id, seq, shard, kind, key_blob, value_blob=None,
               tag_blob=None, expire_at=None):
        """Append one intended operation to a ``pending`` transaction.

        Calls within one transaction are batched in a single SQLite
        transaction and made durable together.
        """
        self._con.execute(
            'INSERT INTO txn_op (seq, txn_id, shard, kind, key_blob,'
            ' value_blob, tag_blob, expire_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (seq, txn_id, shard, kind,
             sqlite3.Binary(key_blob),
             None if value_blob is None else sqlite3.Binary(value_blob),
             None if tag_blob is None else sqlite3.Binary(tag_blob),
             expire_at),
        )

    def begin_op_batch(self):
        """Start a durable batch for appended operations."""
        self._con.execute('BEGIN IMMEDIATE')

    def finish_op_batch(self):
        """Durably commit the current operation batch."""
        self._con.execute('COMMIT')

    def rollback_op_batch(self):
        """Roll back the current operation batch."""
        self._con.execute('ROLLBACK')

    def mark_committed(self, txn_id):
        """Durably transition the transaction to ``committed``."""
        now = time.time()
        con = self._con
        con.execute('BEGIN IMMEDIATE')
        try:
            con.execute(
                'UPDATE txn SET state = ?, updated_at = ? WHERE txn_id = ?',
                (COMMITTED, now, txn_id),
            )
            con.execute('COMMIT')
        except BaseException:
            con.execute('ROLLBACK')
            raise

    def discard(self, txn_id):
        """Remove a transaction and all of its operations (failure path)."""
        con = self._con
        con.execute('BEGIN IMMEDIATE')
        try:
            con.execute('DELETE FROM txn_op WHERE txn_id = ?', (txn_id,))
            con.execute('DELETE FROM txn WHERE txn_id = ?', (txn_id,))
            con.execute('COMMIT')
        except BaseException:
            con.execute('ROLLBACK')
            raise

    def state(self, txn_id):
        """Return the current state of ``txn_id`` or None if unknown."""
        row = self._con.execute(
            'SELECT state FROM txn WHERE txn_id = ?', (txn_id,)
        ).fetchone()
        return None if row is None else row[0]

    def discard_if_pending(self, txn_id):
        """Discard a transaction only while it is still ``pending``.

        Once the durable ``committed`` marker exists, the row must survive
        so that recovery can replay it; deleting it could leave the shards
        in a mixed state.

        :return: True if the row was removed, False if it was already
            committed (or disappeared)
        """
        con = self._con
        con.execute('BEGIN IMMEDIATE')
        try:
            row = con.execute(
                'SELECT state FROM txn WHERE txn_id = ?', (txn_id,)
            ).fetchone()
            if row is None or row[0] != PENDING:
                con.execute('ROLLBACK')
                return False
            con.execute('DELETE FROM txn_op WHERE txn_id = ?', (txn_id,))
            con.execute('DELETE FROM txn WHERE txn_id = ?', (txn_id,))
            con.execute('COMMIT')
            return True
        except BaseException:
            con.execute('ROLLBACK')
            raise

    def unfinished(self):
        """Return ``[(txn_id, state), ...]`` for journal transactions.

        Rows are ordered so that transactions finish in the same order they
        were started, which matches the global write-lock ordering.
        """
        rows = self._con.execute(
            'SELECT txn_id, state FROM txn ORDER BY created_at, txn_id'
        ).fetchall()
        return rows

    def operations(self, txn_id):
        """Return all recorded operations for ``txn_id`` in apply order."""
        return self._con.execute(
            'SELECT seq, shard, kind, key_blob, value_blob, tag_blob,'
            ' expire_at FROM txn_op WHERE txn_id = ? ORDER BY seq',
            (txn_id,),
        ).fetchall()

    def close(self):
        """Close the coordinator connection."""
        self._con.close()
