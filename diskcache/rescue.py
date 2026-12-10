"""Capacity-evicted value rescue (salvage) mode for DiskCache.

This module implements :class:`RescueCache`, an optional cache mode intended
for *new* cache directories on a single Linux machine shared by several
processes.  It stores string keys mapping to byte-string values that never
expire.  Two independently configured byte budgets are maintained:

* an **active** budget for the live key/value data, and
* a **rescue** budget for values that were pushed out of the active budget by
  capacity eviction.

When a write does not fit in the active budget, active entries are evicted in
FIFO order (oldest enqueued first; reads never change the order).  Every
evicted value receives its own *rescue credential*.  Credentials can be
listed together with their original keys and used to read back the exact
bytes that were evicted.  When the rescue budget is exceeded, the oldest
credentials are purged first.

A valid credential can *restore* the original value under its original key.
Restoration is atomic with any further eviction and credential changes it
causes.  Read transactions pin both the active keys and the rescue
credentials to a single commit point, so long-lived readers keep seeing
"their" data while other processes write, rescue and compact.

Persistence relies on SQLite in WAL mode with ``synchronous=FULL``: a crash
or an incomplete WAL tail from an uncommitted transaction leaves every
committed transaction intact and every partial change invisible after the
directory is reopened.

The module only depends on the Python standard library.
"""

import contextlib
import errno
import fcntl
import hashlib
import os
import os.path as op
import sqlite3
import tempfile
import threading
import time

DBNAME = 'rescue.db'
BLOBSDIR = 'blobs'
READERSDIR = 'readers'

# Bump when the on-disk schema changes incompatibly.
SCHEMA_VERSION = 1

# Environment variable used by the test-suite to simulate a process dying in
# the middle of :meth:`RescueCache.compact`.  Not part of the public API.
_CRASH_ENV = 'RESCUE_CACHE_CRASH'


class RescueCacheError(Exception):
    """Base class for errors raised by :class:`RescueCache`."""


class ValueTooLargeError(RescueCacheError):
    """Raised when a single value exceeds the active byte limit."""


class RescueConflictError(RescueCacheError):
    """Raised when a rescue targets a key that already has a live value."""


class UnknownCredentialError(RescueCacheError):
    """Raised when an unknown, purged or expired credential token is used."""


class RescueCacheTimeout(RescueCacheError):
    """Raised when the SQLite write lock cannot be acquired in time."""


class Credential:
    """A handle on a value waiting to be rescued.

    Credential objects are immutable snapshots of metadata.  The :attr:`token`
    string is the opaque handle accepted by
    :meth:`RescueCache.read_credential` and :meth:`RescueCache.rescue` (and
    the corresponding :class:`ReadTransaction` methods).

    """

    __slots__ = ('token', 'key', 'size', 'created_seq')

    def __init__(self, credential_id, key, size, created_seq):
        self.token = 'rc1-%d' % credential_id
        self.key = key
        self.size = size
        self.created_seq = created_seq

    def __repr__(self):
        return (
            'Credential(token=%r, key=%r, size=%d, created_seq=%d)'
            % (self.token, self.key, self.size, self.created_seq)
        )

    def __eq__(self, other):
        if not isinstance(other, Credential):
            return NotImplemented
        return self.token == other.token

    def __hash__(self):
        return hash(self.token)

    @staticmethod
    def parse_id(token):
        """Return the numeric credential id embedded in `token`."""
        if not isinstance(token, str) or not token.startswith('rc1-'):
            raise UnknownCredentialError('invalid credential token: %r' % (token,))
        try:
            return int(token[4:])
        except ValueError:
            raise UnknownCredentialError(
                'invalid credential token: %r' % (token,)
            ) from None


class ReadTransaction:
    """Snapshot read transaction.

    A read transaction pins the active key set, every value and the set of
    rescue credentials to one commit point.  Other processes may freely write,
    rescue and compact while the transaction is open; reads performed through
    it still return the bytes visible at that commit point.

    Instances are created by :meth:`RescueCache.read_transaction` and must be
    closed (used as a context manager or via :meth:`close`).

    """

    def __init__(self, cache):
        self._cache = cache
        self._con = None
        self._registry = None
        self._lock_fd = None
        self._lock_path = None
        self._reader_id = None
        self._snapshot_seq = None
        self._closed = True

    # Context manager / lifecycle -----------------------------------------

    def __enter__(self):
        cache = self._cache
        if not self._closed:
            raise RescueCacheError('read transaction already open')

        # Dedicated connection whose *only* job is to hold an open read
        # transaction.  In autocommit mode each standalone SELECT would end
        # its read lock immediately, so the snapshot must be kept alive with
        # an explicit BEGIN; every statement inside then sees one snapshot.
        con = sqlite3.connect(
            op.join(cache.directory, DBNAME),
            timeout=cache.timeout,
            isolation_level=None,
        )
        con.execute('PRAGMA busy_timeout = %d' % int(cache.timeout * 1000))
        con.execute('BEGIN')

        # This first read establishes and pins the WAL commit point.
        row = con.execute(
            "SELECT value FROM meta WHERE key = 'next_seq'"
        ).fetchone()
        snapshot_seq = row[0] - 1

        # A second, autocommit connection registers the reader so this
        # long-lived snapshot never itself holds a write lock (which would
        # block every other writer for the lifetime of the transaction).
        registry = sqlite3.connect(
            op.join(cache.directory, DBNAME),
            timeout=cache.timeout,
            isolation_level=None,
        )
        reader_id = None
        lock_fd = None
        lock_path = None
        try:
            registry.execute(
                'PRAGMA busy_timeout = %d' % int(cache.timeout * 1000)
            )
            cur = registry.execute(
                'INSERT INTO readers (pid, snapshot_seq, started_at)'
                ' VALUES (?, ?, ?)',
                (os.getpid(), snapshot_seq, time.time()),
            )
            reader_id = cur.lastrowid

            lock_path = op.join(
                cache.directory, READERSDIR, 'reader-%d.lock' % reader_id
            )
            lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
            # The shared lock is released automatically by the kernel if
            # this process dies, which lets other processes detect stale
            # readers.
            fcntl.flock(lock_fd, fcntl.LOCK_SH)
            os.ftruncate(lock_fd, 0)
            os.write(lock_fd, ('%d\n' % os.getpid()).encode('ascii'))
        except BaseException:
            if reader_id is not None:
                with contextlib.suppress(sqlite3.Error):
                    registry.execute(
                        'DELETE FROM readers WHERE id = ?', (reader_id,)
                    )
            registry.close()
            if lock_fd is not None:
                with contextlib.suppress(OSError):
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                os.close(lock_fd)
            if lock_path is not None:
                with contextlib.suppress(OSError):
                    os.unlink(lock_path)
            with contextlib.suppress(sqlite3.Error):
                con.execute('ROLLBACK')
            con.close()
            raise

        self._con = con
        self._registry = registry
        self._lock_fd = lock_fd
        self._lock_path = lock_path
        self._reader_id = reader_id
        self._snapshot_seq = snapshot_seq
        self._closed = False
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def close(self):
        """Close the transaction and release its snapshot pin."""
        if self._closed:
            return
        self._closed = True
        con = self._con
        registry = self._registry
        lock_fd, lock_path = self._lock_fd, self._lock_path
        self._con = self._registry = self._lock_fd = self._lock_path = None
        # Deregister while the snapshot is still held so a concurrent compact
        # cannot have removed anything this reader might still touch.
        with contextlib.suppress(sqlite3.Error):
            registry.execute(
                'DELETE FROM readers WHERE id = ?', (self._reader_id,)
            )
        registry.close()
        try:
            with contextlib.suppress(sqlite3.Error):
                con.execute('ROLLBACK')
        finally:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(lock_fd)
            with contextlib.suppress(OSError):
                os.unlink(lock_path)
            con.close()

    # Properties -----------------------------------------------------------

    @property
    def snapshot_seq(self):
        """Commit sequence number this transaction is pinned to."""
        if self._closed:
            raise RescueCacheError('read transaction is closed')
        return self._snapshot_seq

    # Reads ----------------------------------------------------------------

    def get(self, key, default=None):
        """Return the value for `key` as of the pinned commit point."""
        self._check_open()
        RescueCache._check_key(key)
        row = self._con.execute(
            'SELECT v.blob_id, v.size FROM entries e'
            ' JOIN versions v ON v.id = e.version_id'
            ' WHERE e.key = ? AND e.start_seq <= ?'
            ' AND (e.end_seq IS NULL OR e.end_seq > ?)',
            (key, self._snapshot_seq, self._snapshot_seq),
        ).fetchone()
        if row is None:
            return default
        return self._cache._read_blob(row[0], row[1])

    def __contains__(self, key):
        self._check_open()
        RescueCache._check_key(key)
        row = self._con.execute(
            'SELECT 1 FROM entries'
            ' WHERE key = ? AND start_seq <= ?'
            ' AND (end_seq IS NULL OR end_seq > ?)',
            (key, self._snapshot_seq, self._snapshot_seq),
        ).fetchone()
        return row is not None

    def keys(self):
        """Return the active keys visible at the pinned commit point."""
        self._check_open()
        rows = self._con.execute(
            'SELECT key FROM entries'
            ' WHERE start_seq <= ?'
            ' AND (end_seq IS NULL OR end_seq > ?)'
            ' ORDER BY key',
            (self._snapshot_seq, self._snapshot_seq),
        ).fetchall()
        return [row[0] for row in rows]

    def credentials(self):
        """Return rescue credentials visible at the pinned commit point."""
        self._check_open()
        rows = self._con.execute(
            'SELECT c.id, v.key, v.size, c.created_seq'
            ' FROM credentials c JOIN versions v ON v.id = c.version_id'
            ' WHERE c.created_seq <= ?'
            ' AND (c.invalidated_seq IS NULL OR c.invalidated_seq > ?)'
            ' ORDER BY c.created_seq',
            (self._snapshot_seq, self._snapshot_seq),
        ).fetchall()
        return [Credential(*row) for row in rows]

    def read_credential(self, token):
        """Return the bytes referenced by `token` at the pinned commit point."""
        self._check_open()
        credential_id = Credential.parse_id(token)
        row = self._con.execute(
            'SELECT c.created_seq, c.invalidated_seq, v.blob_id, v.size'
            ' FROM credentials c JOIN versions v ON v.id = c.version_id'
            ' WHERE c.id = ?',
            (credential_id,),
        ).fetchone()
        if row is None or row[0] > self._snapshot_seq or (
            row[1] is not None and row[1] <= self._snapshot_seq
        ):
            raise UnknownCredentialError(
                'credential %r is not visible at commit point %d'
                % (token, self._snapshot_seq)
            )
        return self._cache._read_blob(row[2], row[3])

    def _check_open(self):
        if self._closed:
            raise RescueCacheError('read transaction is closed')


class RescueCache:
    """Persistent byte-string cache with capacity eviction and rescue.

    :param str directory: cache directory.  A new rescue cache is created when
        the directory holds no database; an existing rescue cache is reopened.
        Directories containing an unrelated SQLite database are rejected.
    :param int active_limit: maximum total bytes of live values.  Required for
        new caches; optional when reopening (the stored value is used).
    :param int rescue_limit: maximum total bytes held behind rescue
        credentials.  Required for new caches; optional when reopening.
    :param float timeout: seconds to wait for the cross-process write lock.

    """

    def __init__(self, directory, active_limit=None, rescue_limit=None,
                 timeout=30.0):
        if active_limit is not None and (
            not isinstance(active_limit, int) or active_limit < 0
        ):
            raise ValueError('active_limit must be a non-negative int')
        if rescue_limit is not None and (
            not isinstance(rescue_limit, int) or rescue_limit < 0
        ):
            raise ValueError('rescue_limit must be a non-negative int')

        directory = op.expanduser(op.expandvars(str(directory)))
        self._directory = directory
        self._timeout = float(timeout)
        self._local = threading.local()
        self._pid = None
        self._lock = threading.RLock()
        self._closed = False

        os.makedirs(directory, mode=0o755, exist_ok=True)
        os.makedirs(op.join(directory, BLOBSDIR), mode=0o755, exist_ok=True)
        os.makedirs(op.join(directory, READERSDIR), mode=0o755, exist_ok=True)

        db_path = op.join(directory, DBNAME)
        fresh = not op.exists(db_path)
        if fresh and (active_limit is None or rescue_limit is None):
            raise ValueError(
                'active_limit and rescue_limit are required'
                ' for a new rescue cache directory'
            )

        con = self._con
        # FULL makes every WAL commit durable so a torn WAL tail can only
        # belong to an uncommitted transaction, which SQLite discards.
        con.execute('PRAGMA journal_mode = WAL')
        con.execute('PRAGMA synchronous = FULL')
        con.execute('PRAGMA busy_timeout = %d' % int(self._timeout * 1000))
        con.execute('PRAGMA foreign_keys = ON')

        # Schema creation is idempotent.  Reject an unrelated database first
        # so a foreign directory is never polluted with rescue tables.
        tables = {
            row[0]
            for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        foreign = tables - {
            'meta', 'blobs', 'versions', 'entries',
            'credentials', 'readers', 'rescue_meta',
            'sqlite_sequence',
        }
        if foreign:
            raise RescueCacheError(
                'database at %r is not a rescue cache' % directory
            )

        self._create_schema(con)
        # Initializing the marker/limits is serialized with BEGIN IMMEDIATE
        # so that several processes opening a brand-new directory at the
        # same time cannot mistake a partially initialized database for an
        # unrelated one.
        with self._write_txn() as txn:
            mode = txn.execute('SELECT mode FROM rescue_meta').fetchone()
            if mode is None:
                if active_limit is None or rescue_limit is None:
                    raise ValueError(
                        'active_limit and rescue_limit are required'
                        ' for a new rescue cache directory'
                    )
                self._initialize_meta(txn, active_limit, rescue_limit)
            elif mode[0] != 'rescue':
                raise RescueCacheError(
                    'database at %r is not a rescue cache' % directory
                )
            elif active_limit is not None and (
                active_limit != self._meta_int_txn(txn, 'active_limit')
            ):
                raise ValueError(
                    'active_limit=%d does not match the stored limit'
                    % active_limit
                )
            elif rescue_limit is not None and (
                rescue_limit != self._meta_int_txn(txn, 'rescue_limit')
            ):
                raise ValueError(
                    'rescue_limit=%d does not match the stored limit'
                    % rescue_limit
                )

        # Readers of a previous process incarnation may have left stale rows.
        self._sweep_stale_readers(con)
        # Blob files whose writers died before commit.
        self._sweep_orphan_blobs(con)

    # Schema / initialization ---------------------------------------------

    @staticmethod
    def _create_schema(con):
        con.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            -- One row per distinct value content ever referenced.
            CREATE TABLE IF NOT EXISTS blobs (
                id   TEXT PRIMARY KEY,
                size INTEGER NOT NULL
            );
            -- One row per written or rescued value version.
            CREATE TABLE IF NOT EXISTS versions (
                id             INTEGER PRIMARY KEY,
                key            TEXT NOT NULL,
                blob_id        TEXT NOT NULL REFERENCES blobs(id),
                size           INTEGER NOT NULL,
                enq_seq        INTEGER NOT NULL,
                present        INTEGER NOT NULL,
                superseded_seq INTEGER
            );
            -- Temporal rows describing which version each key held and when.
            CREATE TABLE IF NOT EXISTS entries (
                key        TEXT NOT NULL,
                version_id INTEGER NOT NULL REFERENCES versions(id),
                start_seq  INTEGER NOT NULL,
                end_seq    INTEGER
            );
            CREATE INDEX IF NOT EXISTS entries_live
                ON entries(key, end_seq);
            -- One row per rescue credential (capacity eviction only).
            CREATE TABLE IF NOT EXISTS credentials (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                version_id       INTEGER NOT NULL REFERENCES versions(id),
                created_seq      INTEGER NOT NULL,
                invalidated_seq  INTEGER
            );
            CREATE INDEX IF NOT EXISTS credentials_order
                ON credentials(created_seq);
            -- Live snapshot readers; protected by flock files on disk.
            CREATE TABLE IF NOT EXISTS readers (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                pid          INTEGER NOT NULL,
                snapshot_seq INTEGER NOT NULL,
                started_at   REAL NOT NULL
            );
            -- Single-row marker that distinguishes rescue caches from other
            -- SQLite databases that may live in a given directory.
            CREATE TABLE IF NOT EXISTS rescue_meta (
                mode TEXT NOT NULL
            );
            """
        )

    def _initialize_meta(self, con, active_limit, rescue_limit):
        con.execute(
            "INSERT INTO rescue_meta (mode) VALUES ('rescue')"
        )
        con.execute(
            'INSERT INTO meta (key, value) VALUES'
            " ('schema_version', ?),"
            " ('active_limit', ?),"
            " ('rescue_limit', ?),"
            " ('next_seq', 1)",
            (SCHEMA_VERSION, active_limit, rescue_limit),
        )

    # Connection handling --------------------------------------------------

    @property
    def directory(self):
        """Cache directory path."""
        return self._directory

    @property
    def timeout(self):
        """Write-lock timeout in seconds."""
        return self._timeout

    @property
    def _con(self):
        # Recreate the connection after a fork (matching diskcache.core).
        pid = os.getpid()
        if self._pid != pid:
            self._close_con()
            self._pid = pid
        con = getattr(self._local, 'con', None)
        if con is None:
            con = sqlite3.connect(
                op.join(self._directory, DBNAME),
                timeout=self._timeout,
                isolation_level=None,
            )
            con.execute(
                'PRAGMA busy_timeout = %d' % int(self._timeout * 1000)
            )
            self._local.con = con
        return con

    def _close_con(self):
        con = getattr(self._local, 'con', None)
        if con is not None:
            with contextlib.suppress(sqlite3.Error):
                con.close()
            self._local.con = None

    def _execute(self, con, statement, params=()):
        """Run a statement, retrying on SQLITE_BUSY until timeout."""
        deadline = time.time() + self._timeout
        while True:
            try:
                return con.execute(statement, params)
            except sqlite3.OperationalError as exc:
                if str(exc) != 'database is locked' or time.time() > deadline:
                    raise RescueCacheTimeout(str(exc)) from exc
                time.sleep(0.005)

    @contextlib.contextmanager
    def _write_txn(self):
        """Serialize writers in-process; BEGIN IMMEDIATE serializes them
        across processes.  Everything between begin and commit either becomes
        visible together or is rolled back together."""
        with self._lock:
            con = self._con
            self._execute(con, 'BEGIN IMMEDIATE')
            try:
                yield con
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    con.execute('ROLLBACK')
                raise
            else:
                con.execute('COMMIT')

    def _next_seq(self, con):
        """Allocate the commit sequence number for this write transaction."""
        seq = con.execute(
            "SELECT value FROM meta WHERE key = 'next_seq'"
        ).fetchone()[0]
        con.execute(
            "UPDATE meta SET value = ? WHERE key = 'next_seq'", (seq + 1,)
        )
        return seq

    # Configuration --------------------------------------------------------

    def _meta_int(self, key):
        return self._con.execute(
            'SELECT value FROM meta WHERE key = ?', (key,)
        ).fetchone()[0]

    @staticmethod
    def _meta_int_txn(con, key):
        return con.execute(
            'SELECT value FROM meta WHERE key = ?', (key,)
        ).fetchone()[0]

    @property
    def active_limit(self):
        """Configured live-value byte limit."""
        return self._meta_int('active_limit')

    @property
    def rescue_limit(self):
        """Configured rescue-area byte limit."""
        return self._meta_int('rescue_limit')

    # Validation -----------------------------------------------------------

    @staticmethod
    def _check_key(key):
        if not isinstance(key, str):
            raise TypeError('keys must be str, got %r' % type(key).__name__)
        if not key:
            raise ValueError('keys must be non-empty')

    @staticmethod
    def _check_value(value):
        if not isinstance(value, bytes):
            raise TypeError(
                'values must be bytes, got %r' % type(value).__name__
            )

    # Blob storage ---------------------------------------------------------

    def _blob_path(self, blob_id):
        return op.join(self._directory, BLOBSDIR, blob_id[:2], blob_id)

    def _write_blob(self, blob_id, data):
        """Materialize a content-addressed blob atomically.

        Safe under concurrent writers: identical content produces the same
        target name, so a lost rename race simply means the content already
        exists.  A transient ``ENOENT`` (for instance the shard directory
        being recreated by another process) is retried a few times.

        """
        path = self._blob_path(blob_id)
        if op.exists(path):
            return
        parent = op.dirname(path)
        os.makedirs(parent, mode=0o755, exist_ok=True)
        last_exc = None
        for _attempt in range(5):
            fd, tmp = tempfile.mkstemp(
                prefix='.' + blob_id[:8] + '-', suffix='.tmp', dir=parent
            )
            try:
                with os.fdopen(fd, 'wb') as handle:
                    handle.write(data)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp, path)
                self._fsync_dir(parent)
                return
            except FileNotFoundError as exc:
                # The temp file or shard directory vanished (a concurrent
                # reaper or directory re-creation).  Retry from scratch.
                last_exc = exc
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                os.makedirs(parent, mode=0o755, exist_ok=True)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
        raise RescueCacheError(
            'could not materialize blob %r: %r' % (blob_id, last_exc)
        )

    def _read_blob(self, blob_id, expected_size):
        path = self._blob_path(blob_id)
        with open(path, 'rb') as handle:
            data = handle.read()
        if len(data) != expected_size:
            raise RescueCacheError(
                'blob %r is corrupt: expected %d bytes, found %d'
                % (blob_id, expected_size, len(data))
            )
        digest = hashlib.sha256(data).hexdigest()
        if digest != blob_id:
            raise RescueCacheError(
                'blob %r failed checksum verification' % blob_id
            )
        return data

    @staticmethod
    def _fsync_dir(path):
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    # Temp files younger than this are assumed to belong to an in-flight
    # writer and are never touched by the startup sweep.
    _TMP_GRACE_SECONDS = 60.0

    def _sweep_orphan_blobs(self, con):
        """Reclaim only stale temp files left by a crashed writer.

        Final-named blob files are *not* deleted here: a concurrent writer
        may have materialized one an instant before committing its database
        row, so the file can be momentarily unreferenced yet still needed.
        Such blobs are reclaimed safely inside :meth:`compact`, where the
        write transaction guarantees every committed row is visible.

        """
        now = time.time()
        blobs_root = op.join(self._directory, BLOBSDIR)
        for name in sorted(os.listdir(blobs_root)):
            sub = op.join(blobs_root, name)
            if not op.isdir(sub):
                continue
            for entry in sorted(os.listdir(sub)):
                if not (entry.startswith('.') and entry.endswith('.tmp')):
                    continue
                path = op.join(sub, entry)
                try:
                    age = now - op.getmtime(path)
                except OSError:
                    continue
                if age < self._TMP_GRACE_SECONDS:
                    continue
                with contextlib.suppress(OSError):
                    os.unlink(path)

    # Reader liveness ------------------------------------------------------

    @staticmethod
    def _lock_is_live(lock_path):
        """A lock file is live exactly when some process still holds it."""
        try:
            fd = os.open(lock_path, os.O_RDONLY)
        except OSError:
            return False
        try:
            try:
                # Probe with an exclusive lock: it fails if any shared or
                # exclusive lock is currently held.
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                    return True
                raise
            return False
        finally:
            os.close(fd)

    def _sweep_stale_readers(self, con):
        readers_root = op.join(self._directory, READERSDIR)
        rows = con.execute('SELECT id FROM readers').fetchall()
        for (reader_id,) in rows:
            lock_path = op.join(
                readers_root, 'reader-%d.lock' % reader_id
            )
            if not op.exists(lock_path) or not self._lock_is_live(lock_path):
                con.execute('DELETE FROM readers WHERE id = ?', (reader_id,))
                with contextlib.suppress(OSError):
                    os.unlink(lock_path)

    # Public write API -----------------------------------------------------

    def set(self, key, value):
        """Store `value` under `key`, evicting older active entries if needed.

        A write whose single value exceeds :attr:`active_limit` is rejected
        wholesale with :class:`ValueTooLargeError` and changes nothing.
        Overwriting an existing key follows normal cache semantics and never
        produces a credential; only capacity eviction does.

        """
        self._check_open()
        self._check_key(key)
        self._check_value(value)
        size = len(value)
        if size > self.active_limit:
            raise ValueTooLargeError(
                'value size %d exceeds active_limit %d'
                % (size, self.active_limit)
            )

        blob_id = hashlib.sha256(value).hexdigest()
        # Materialize before opening the write transaction so a filesystem
        # failure leaves the database untouched.
        self._write_blob(blob_id, value)

        with self._write_txn() as con:
            seq = self._next_seq(con)

            # Retire the previous version of this key, if any.  Overwrites
            # are ordinary cache semantics: no credential is produced.
            old = con.execute(
                'SELECT e.version_id, v.size, v.enq_seq FROM entries e'
                ' JOIN versions v ON v.id = e.version_id'
                ' WHERE e.key = ? AND e.end_seq IS NULL',
                (key,),
            ).fetchone()
            if old is not None:
                old_version_id, old_size, _old_enq = old
                con.execute(
                    'UPDATE entries SET end_seq = ?'
                    ' WHERE version_id = ? AND end_seq IS NULL',
                    (seq, old_version_id),
                )
                con.execute(
                    'UPDATE versions SET present = 0, superseded_seq = ?'
                    ' WHERE id = ?',
                    (seq, old_version_id),
                )
            else:
                old_size = 0

            con.execute(
                'INSERT INTO blobs (id, size) VALUES (?, ?)'
                ' ON CONFLICT(id) DO NOTHING',
                (blob_id, size),
            )
            con.execute(
                'INSERT INTO versions'
                ' (id, key, blob_id, size, enq_seq, present, superseded_seq)'
                ' VALUES (?, ?, ?, ?, ?, 1, NULL)',
                (seq, key, blob_id, size, seq),
            )
            con.execute(
                'INSERT INTO entries (key, version_id, start_seq, end_seq)'
                ' VALUES (?, ?, ?, NULL)',
                (key, seq, seq),
            )

            # The new entry is already inserted at this point, so the
            # aggregate already includes `size`; only the retired version
            # (if any) must be subtracted.
            active_total = self._active_bytes(con) - old_size
            rescue_total = self._rescue_bytes(con)
            active_total, rescue_total = self._enforce_active(
                con, seq, active_total, rescue_total
            )
            rescue_total = self._enforce_rescue(con, rescue_total)
        return True

    def delete(self, key):
        """Delete `key` if present.  No credential is produced.

        :return: True if a live value was removed, False otherwise.

        """
        self._check_open()
        self._check_key(key)
        with self._write_txn() as con:
            row = con.execute(
                'SELECT e.version_id FROM entries e'
                ' WHERE e.key = ? AND e.end_seq IS NULL',
                (key,),
            ).fetchone()
            if row is None:
                # Still bump the sequence so the commit point advances.
                self._next_seq(con)
                return False
            seq = self._next_seq(con)
            version_id = row[0]
            con.execute(
                'UPDATE entries SET end_seq = ?'
                ' WHERE version_id = ? AND end_seq IS NULL',
                (seq, version_id),
            )
            con.execute(
                'UPDATE versions SET present = 0, superseded_seq = ?'
                ' WHERE id = ?',
                (seq, version_id),
            )
            return True

    def rescue(self, token):
        """Restore the value behind `token` under its original key.

        The credential is consumed in the same atomic commit.  If the original
        key already holds a live value, :class:`RescueConflictError` is raised
        and the credential remains valid for later use.  Any entries pushed
        out to make room receive credentials in the same commit.

        """
        self._check_open()
        credential_id = Credential.parse_id(token)
        with self._write_txn() as con:
            row = con.execute(
                'SELECT c.id, c.invalidated_seq, v.id, v.key, v.blob_id,'
                ' v.size FROM credentials c'
                ' JOIN versions v ON v.id = c.version_id'
                ' WHERE c.id = ?',
                (credential_id,),
            ).fetchone()
            if row is None or row[1] is not None:
                raise UnknownCredentialError(
                    'credential %r is unknown, purged or already used'
                    % (token,)
                )
            _, _, version_id, key, blob_id, size = row

            conflict = con.execute(
                'SELECT 1 FROM entries WHERE key = ? AND end_seq IS NULL',
                (key,),
            ).fetchone()
            if conflict is not None:
                raise RescueConflictError(
                    'key %r already has a live value; credential %r retained'
                    % (key, token)
                )

            seq = self._next_seq(con)
            # The rescued version becomes a brand-new, newest active entry.
            con.execute(
                'INSERT INTO versions'
                ' (id, key, blob_id, size, enq_seq, present, superseded_seq)'
                ' VALUES (?, ?, ?, ?, ?, 1, NULL)',
                (seq, key, blob_id, size, seq),
            )
            con.execute(
                'INSERT INTO entries (key, version_id, start_seq, end_seq)'
                ' VALUES (?, ?, ?, NULL)',
                (key, seq, seq),
            )
            con.execute(
                'UPDATE credentials SET invalidated_seq = ? WHERE id = ?',
                (seq, credential_id),
            )

            active_total = self._active_bytes(con)
            rescue_total = self._rescue_bytes(con) - size
            active_total, rescue_total = self._enforce_active(
                con, seq, active_total, rescue_total
            )
            rescue_total = self._enforce_rescue(con, rescue_total)
        return True

    # Eviction helpers -----------------------------------------------------

    def _enforce_active(self, con, seq, active_total, rescue_total):
        """Evict oldest active entries (FIFO by enqueue sequence) until the
        active budget fits.  Each eviction mints one credential.

        The entry written by the in-flight transaction (``enq_seq == seq``)
        is never considered a victim: it is the entry being written or
        rescued.  If evicting every older entry still cannot make room, the
        caller's whole transaction must be rejected and rolled back.

        """
        limit = self.active_limit
        if active_total <= limit:
            return active_total, rescue_total
        rows = con.execute(
            'SELECT v.id, v.size FROM entries e'
            ' JOIN versions v ON v.id = e.version_id'
            ' WHERE e.end_seq IS NULL AND v.enq_seq < ?'
            ' ORDER BY v.enq_seq ASC',
            (seq,),
        ).fetchall()
        for version_id, size in rows:
            if active_total <= limit:
                break
            con.execute(
                'UPDATE entries SET end_seq = ?'
                ' WHERE version_id = ? AND end_seq IS NULL',
                (seq, version_id),
            )
            con.execute(
                'UPDATE versions SET present = 0, superseded_seq = ?'
                ' WHERE id = ?',
                (seq, version_id),
            )
            con.execute(
                'INSERT INTO credentials'
                ' (version_id, created_seq, invalidated_seq)'
                ' VALUES (?, ?, NULL)',
                (version_id, seq),
            )
            active_total -= size
            rescue_total += size
        if active_total > limit:
            raise ValueTooLargeError(
                'value of %d bytes cannot fit in active_limit %d'
                ' even after evicting every older entry'
                % (active_total, limit)
            )
        return active_total, rescue_total

    def _enforce_rescue(self, con, rescue_total):
        """Purge the oldest credentials while the rescue budget is exceeded."""
        limit = self.rescue_limit
        if rescue_total <= limit:
            return rescue_total
        seq = con.execute(
            "SELECT value FROM meta WHERE key = 'next_seq'"
        ).fetchone()[0] - 1
        rows = con.execute(
            'SELECT c.id, v.size FROM credentials c'
            ' JOIN versions v ON v.id = c.version_id'
            ' WHERE c.invalidated_seq IS NULL'
            ' ORDER BY c.created_seq ASC, c.id ASC'
        ).fetchall()
        for credential_id, size in rows:
            if rescue_total <= limit:
                break
            con.execute(
                'UPDATE credentials SET invalidated_seq = ? WHERE id = ?',
                (seq, credential_id),
            )
            rescue_total -= size
        return rescue_total

    # Public read API (latest commit point) --------------------------------

    def get(self, key, default=None):
        """Return the current value for `key`, or `default` if absent.

        Reads never change eviction order.

        """
        self._check_open()
        self._check_key(key)
        row = self._con.execute(
            'SELECT v.blob_id, v.size FROM entries e'
            ' JOIN versions v ON v.id = e.version_id'
            ' WHERE e.key = ? AND e.end_seq IS NULL',
            (key,),
        ).fetchone()
        if row is None:
            return default
        return self._read_blob(row[0], row[1])

    def __contains__(self, key):
        self._check_open()
        self._check_key(key)
        row = self._con.execute(
            'SELECT 1 FROM entries WHERE key = ? AND end_seq IS NULL',
            (key,),
        ).fetchone()
        return row is not None

    def keys(self):
        """Return the current active keys."""
        self._check_open()
        rows = self._con.execute(
            'SELECT key FROM entries WHERE end_seq IS NULL ORDER BY key'
        ).fetchall()
        return [row[0] for row in rows]

    def list_credentials(self):
        """Return the currently valid rescue credentials, oldest first."""
        self._check_open()
        rows = self._con.execute(
            'SELECT c.id, v.key, v.size, c.created_seq'
            ' FROM credentials c JOIN versions v ON v.id = c.version_id'
            ' WHERE c.invalidated_seq IS NULL'
            ' ORDER BY c.created_seq ASC, c.id ASC'
        ).fetchall()
        return [Credential(*row) for row in rows]

    def read_credential(self, token):
        """Return the bytes referenced by a valid credential `token`."""
        self._check_open()
        credential_id = Credential.parse_id(token)
        row = self._con.execute(
            'SELECT c.invalidated_seq, v.blob_id, v.size'
            ' FROM credentials c JOIN versions v ON v.id = c.version_id'
            ' WHERE c.id = ?',
            (credential_id,),
        ).fetchone()
        if row is None or row[0] is not None:
            raise UnknownCredentialError(
                'credential %r is unknown, purged or already used' % (token,)
            )
        return self._read_blob(row[1], row[2])

    def read_transaction(self):
        """Open a new :class:`ReadTransaction` (use as a context manager)."""
        self._check_open()
        return ReadTransaction(self)

    # Statistics -----------------------------------------------------------

    @staticmethod
    def _active_bytes(con):
        row = con.execute(
            'SELECT COALESCE(SUM(v.size), 0) FROM entries e'
            ' JOIN versions v ON v.id = e.version_id'
            ' WHERE e.end_seq IS NULL'
        ).fetchone()
        return row[0]

    @staticmethod
    def _rescue_bytes(con):
        row = con.execute(
            'SELECT COALESCE(SUM(v.size), 0) FROM credentials c'
            ' JOIN versions v ON v.id = c.version_id'
            ' WHERE c.invalidated_seq IS NULL'
        ).fetchone()
        return row[0]

    def stats(self):
        """Return a dict of budget, credential and commit-point counters."""
        self._check_open()
        con = self._con
        active_count = con.execute(
            'SELECT COUNT(*) FROM entries WHERE end_seq IS NULL'
        ).fetchone()[0]
        credential_count = con.execute(
            'SELECT COUNT(*) FROM credentials WHERE invalidated_seq IS NULL'
        ).fetchone()[0]
        return {
            'active_limit': self.active_limit,
            'rescue_limit': self.rescue_limit,
            'active_bytes': self._active_bytes(con),
            'rescue_bytes': self._rescue_bytes(con),
            'active_count': active_count,
            'credential_count': credential_count,
            'seq': con.execute(
                "SELECT value - 1 FROM meta WHERE key = 'next_seq'"
            ).fetchone()[0],
        }

    # Compaction / space reclamation ---------------------------------------

    def compact(self):
        """Reclaim disk space no longer reachable by any live reader.

        Rows and blob files that predate every open read transaction are
        removed and the SQLite WAL is checkpointed.  Values still visible to
        any open :class:`ReadTransaction` are always retained.  The operation
        is idempotent and safe to run from any process sharing the directory.

        """
        self._check_open()
        con = self._con

        # Drop reader rows whose processes died without closing cleanly.
        self._sweep_stale_readers(con)

        with self._write_txn() as txn:
            # Retention set = rows reachable from the current state OR from
            # at least one live reader's snapshot.  A row is kept when any
            # registered reader can still observe it, so the predicate tests
            # visibility against every snapshot sequence, not merely the
            # oldest one (which would retain long-purged history forever).

            # Historical entry rows that no live snapshot can observe. The
            # currently live rows (end_seq IS NULL) are always retained.
            txn.execute(
                'DELETE FROM entries WHERE end_seq IS NOT NULL'
                ' AND NOT EXISTS ('
                ' SELECT 1 FROM readers r'
                ' WHERE entries.start_seq <= r.snapshot_seq'
                ' AND entries.end_seq > r.snapshot_seq)'
            )
            # Consumed/purged credential rows invisible to every snapshot.
            # Currently valid credentials (invalidated_seq IS NULL) stay.
            txn.execute(
                'DELETE FROM credentials WHERE invalidated_seq IS NOT NULL'
                ' AND NOT EXISTS ('
                ' SELECT 1 FROM readers r'
                ' WHERE credentials.created_seq <= r.snapshot_seq'
                ' AND credentials.invalidated_seq > r.snapshot_seq)'
            )
            # Versions that are neither live nor referenced by retained rows.
            # Capture each deleted version's blob first; a blob is only dead
            # once this transaction removes its last referencing version, so
            # a blob materialized by a not-yet-committed concurrent writer
            # (which has no rows at all) is never selected for deletion.
            candidate_blobs = [
                row[0]
                for row in txn.execute(
                    'SELECT DISTINCT blob_id FROM versions'
                    ' WHERE present = 0 AND NOT EXISTS ('
                    ' SELECT 1 FROM entries e WHERE e.version_id = versions.id)'
                    ' AND NOT EXISTS ('
                    ' SELECT 1 FROM credentials c'
                    ' WHERE c.version_id = versions.id)'
                ).fetchall()
            ]
            txn.execute(
                'DELETE FROM versions WHERE present = 0 AND NOT EXISTS ('
                ' SELECT 1 FROM entries e WHERE e.version_id = versions.id)'
                ' AND NOT EXISTS ('
                ' SELECT 1 FROM credentials c WHERE c.version_id = versions.id)'
            )
            dead_blobs = []
            for blob_id in candidate_blobs:
                still_used = txn.execute(
                    'SELECT 1 FROM versions WHERE blob_id = ? LIMIT 1',
                    (blob_id,),
                ).fetchone()
                if still_used is None:
                    dead_blobs.append(blob_id)
            if dead_blobs:
                placeholders = ','.join('?' * len(dead_blobs))
                txn.execute(
                    'DELETE FROM blobs WHERE id IN (%s)' % placeholders,
                    dead_blobs,
                )

        crash = os.environ.get(_CRASH_ENV)
        if crash == 'after_gc_commit':
            os._exit(1)

        # Unlink only after the metadata commit: a crash here merely leaves an
        # orphan file that a later compact removes.
        for blob_id in dead_blobs:
            with contextlib.suppress(OSError):
                os.unlink(self._blob_path(blob_id))

        # Reclaim final-named blobs whose metadata row vanished in a previous
        # crash between the GC commit and unlink.  Only files older than the
        # grace period are considered, so a blob freshly materialized by a
        # concurrent writer that has not committed its row yet is untouched.
        self._reclaim_orphan_blobs(con)

        if crash == 'after_unlink':
            os._exit(1)

        # Fold the WAL back into the main database file.  TRUNCATE may be
        # blocked by live readers; fall back to a passive checkpoint and try
        # truncation again once readers permit it.
        self._checkpoint(con)
        self._fsync_dir(op.join(self._directory, BLOBSDIR))
        self._fsync_dir(self._directory)

    def _reclaim_orphan_blobs(self, con):
        """Delete stale final-named blob files not referenced in the database."""
        known = {
            row[0] for row in con.execute('SELECT id FROM blobs').fetchall()
        }
        now = time.time()
        blobs_root = op.join(self._directory, BLOBSDIR)
        for name in sorted(os.listdir(blobs_root)):
            sub = op.join(blobs_root, name)
            if not op.isdir(sub):
                continue
            for entry in sorted(os.listdir(sub)):
                if entry.startswith('.'):
                    continue
                path = op.join(sub, entry)
                if entry in known:
                    continue
                try:
                    if now - op.getmtime(path) < self._TMP_GRACE_SECONDS:
                        continue
                except OSError:
                    continue
                with contextlib.suppress(OSError):
                    os.unlink(path)

    def _checkpoint(self, con):
        # A TRUNCATE checkpoint blocks until every reader releases its
        # snapshot; with long-lived readers it would stall for the whole
        # busy_timeout.  Bound the wait and fall back to a non-blocking
        # PASSIVE checkpoint, which still folds completed frames into the
        # main database.  A later compact with no readers truncates the WAL.
        saved = con.execute('PRAGMA busy_timeout').fetchone()[0]
        try:
            con.execute('PRAGMA busy_timeout = 250')
            result = con.execute(
                'PRAGMA wal_checkpoint(TRUNCATE)'
            ).fetchone()
            if result[0] == 0:
                return
            con.execute('PRAGMA wal_checkpoint(PASSIVE)')
        finally:
            con.execute('PRAGMA busy_timeout = %d' % saved)

    # Lifecycle ------------------------------------------------------------

    def _check_open(self):
        if self._closed:
            raise RescueCacheError('cache is closed')

    def close(self):
        """Close this process's connection to the cache directory."""
        if self._closed:
            return
        self._closed = True
        self._close_con()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
