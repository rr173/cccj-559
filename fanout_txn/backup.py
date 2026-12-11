"""Consistent full and incremental backups for a transactional fanout cache.

The cache is shared by several writer processes and every shard is a separate
SQLite database.  A backup must nevertheless describe *one complete commit
point*: a transaction spanning several shards may never be split across the
snapshot boundary.  Writers must also be allowed to keep committing while the
(possibly large) value bytes are copied to the backup disk.

Snapshot protocol
-----------------
Capturing a snapshot takes the cache's existing global write lock only for a
short metadata phase -- the same lock every transaction and single-key write
already uses:

1. Acquire the global lock.  No transaction can be half-applied: a transaction
   holds this lock for its journal intent, its commit marker and all of its
   shard applications.
2. Run coordinator recovery.  A transaction committed by a process that died
   while applying it is replayed to completion; a transaction whose outcome was
   never made durable is discarded.  The cache is therefore at a clean,
   complete commit point.
3. For every shard, open a short SQLite read transaction, read the ``Cache``
   rows and hard-link every referenced value file into a private staging
   directory inside the cache.  Value files in diskcache are immutable once
   written (an update gets a new random filename), so a hard link preserves
   the exact bytes even if a later write or cull removes the original name.
4. Release the lock.

After step 4 writers, culling and other maintenance may run freely.  The
staging directory is an independent point-in-time view and the backup process
reads it without holding any source-cache lock.

Backup layout
-------------
::

    <backup-dir>/
    ├── blobs/<xx>/<sha256>           # immutable, content-addressed bytes
    ├── points/<point-id>.point.json  # one completed backup point
    └── tmp/                          # active backup only; safe to ignore

A point manifest lists *every* key present at that point (so a key deleted
between two backups is absent from the later manifest) and references blobs by
SHA-256.  A blob that already exists is never written again, which makes the
second and later backups incremental on disk: unchanged values cost no backup
space at all.

A manifest is published atomically with an fsync + rename, and every blob is
fsynced and renamed into place before the manifest is written.  Consequently:

* an interrupted backup has no manifest and is not a restore point;
* previously completed points are unaffected by an interrupted backup;
* any completed point can be restored on a machine that has the backup
  directory but not the source cache.

Point snapshots are independent.  Two backups may start at different commit
points and overlap; each manifest describes the view captured when *that*
backup started, regardless of which one finishes first.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import os
import os.path as op
import pickle
import shutil
import sqlite3
import tempfile
import time
import uuid

from diskcache.core import (
    DBNAME,
    MODE_BINARY,
    MODE_PICKLE,
    MODE_RAW,
    MODE_TEXT,
)


BACKUP_FORMAT = 'fanout-txn-backup/1'

BLOBS_DIR = 'blobs'
POINTS_DIR = 'points'
TMP_DIR = 'tmp'

# Staging lives on the source cache filesystem so value files can be
# hard-linked (no data copy) while the global lock is held.
STAGING_DIR = 'backup-staging'

_CHUNK = 1 << 20
_MAX_SNAPSHOT_ATTEMPTS = 5

# Test-only crash hook.  When the environment variable names a phase, the
# backup process hard-exits (like SIGKILL) at that phase.  Values:
#   after_snapshot  - snapshot captured, no blob written yet
#   partial_blob    - half of the first new blob written to the backup disk
#   before_manifest - every blob durable, manifest not yet published
_CRASH_ENV = 'FANOUT_TXN_BACKUP_CRASH'


def _crash_if(phase):
    if os.environ.get(_CRASH_ENV) == phase:
        os._exit(137)


class BackupError(RuntimeError):
    """Base class for backup and restore errors."""


class BackupCorruptError(BackupError):
    """A backup point or one of its blobs is missing or inconsistent."""


class BackupNotFoundError(BackupError, LookupError):
    """The requested backup point does not exist (or was never completed)."""


class BackupTargetError(BackupError):
    """The restore destination is not usable."""


class BackupBusyError(BackupError):
    """A backup cannot be started from inside an open transaction."""


class _SnapshotRetry(Exception):
    """A value file disappeared while the snapshot was being taken."""


# --------------------------------------------------------------------- paths
def _backup_paths(backup_dir):
    root = op.abspath(os.fspath(backup_dir))
    return {
        'root': root,
        'blobs': op.join(root, BLOBS_DIR),
        'points': op.join(root, POINTS_DIR),
        'tmp': op.join(root, TMP_DIR),
    }


def _ensure_backup_layout(backup_dir):
    paths = _backup_paths(backup_dir)
    for name in ('root', 'blobs', 'points', 'tmp'):
        os.makedirs(paths[name], exist_ok=True)
    return paths


def _blob_path(backup_dir, digest):
    paths = _backup_paths(backup_dir)
    return op.join(paths['blobs'], digest[:2], digest)


def _point_path(backup_dir, point_id):
    return op.join(_backup_paths(backup_dir)['points'],
                   point_id + '.point.json')


def _fsync_dir(path):
    """Best-effort fsync of a directory entry (Linux/POSIX)."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write_json(path, payload):
    directory = op.dirname(path)
    os.makedirs(directory, exist_ok=True)
    tmp_dir = op.join(op.dirname(directory), TMP_DIR)
    os.makedirs(tmp_dir, exist_ok=True)
    tmp_path = op.join(tmp_dir, uuid.uuid4().hex + '.json.part')
    data = json.dumps(
        payload, sort_keys=True, separators=(',', ':')
    ).encode('utf-8')
    try:
        with open(tmp_path, 'wb') as writer:
            writer.write(data)
            writer.flush()
            os.fsync(writer.fileno())
        os.replace(tmp_path, path)
        _fsync_dir(directory)
        _fsync_dir(op.dirname(directory))
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def _fsync_file(path):
    with open(path, 'rb') as reader:
        os.fsync(reader.fileno())


# ------------------------------------------------------------------ encoding
def _b64(data):
    return base64.b64encode(data).decode('ascii')


def _unb64(text):
    return base64.b64decode(text.encode('ascii'))


def _encode_key(db_key, raw):
    """Turn a Cache.key column value into a portable pickled key."""
    # pylint: disable=unidiomatic-typecheck
    if raw:
        key = bytes(db_key) if isinstance(db_key, (bytes, bytearray,
                                                   memoryview)) else db_key
    else:
        key = pickle.loads(bytes(db_key))
    return _b64(pickle.dumps(key, protocol=4))


def _decode_key(encoded):
    return pickle.loads(_unb64(encoded))


def _encode_scalar(value):
    if value is None:
        return None
    return _b64(pickle.dumps(value, protocol=4))


def _decode_scalar(encoded):
    if encoded is None:
        return None
    return pickle.loads(_unb64(encoded))


# ------------------------------------------------------------------- points
class BackupPoint:
    """A completed, restorable backup point.

    Instances are returned by :func:`backup_full`,
    :func:`backup_incremental` and :func:`list_backups`.  ``id`` and
    ``point_id`` are the same opaque identifier; it can be passed back to
    :func:`restore_backup` (or to a cache's ``restore_backup`` method).
    """

    def __init__(self, manifest, backup_dir):
        self.manifest = manifest
        self.id = manifest['id']
        self.point_id = self.id
        self.kind = manifest.get('kind', 'full')
        self.started_at = manifest.get('started_at')
        self.finished_at = manifest.get('finished_at')
        self.base_id = manifest.get('base')
        self.shards = manifest.get('shards')
        self.key_count = manifest.get('key_count', len(manifest.get('entries',
                                                                    ())))
        self.directory = op.abspath(os.fspath(backup_dir))
        self.manifest_path = _point_path(self.directory, self.id)

    def to_dict(self):
        """Return the point metadata (without the entry list)."""
        return {
            'id': self.id,
            'kind': self.kind,
            'started_at': self.started_at,
            'finished_at': self.finished_at,
            'base': self.base_id,
            'shards': self.shards,
            'key_count': self.key_count,
        }

    def __str__(self):
        return self.id

    def __repr__(self):
        return ('BackupPoint(id=%r, kind=%r, started_at=%r, keys=%d)'
                % (self.id, self.kind, self.started_at, self.key_count))

    def __eq__(self, other):
        if isinstance(other, BackupPoint):
            return self.id == other.id
        if isinstance(other, str):
            return self.id == other
        return NotImplemented

    def __hash__(self):
        return hash(self.id)


def _read_manifest(path):
    try:
        with open(path, 'r', encoding='utf-8') as reader:
            manifest = json.load(reader)
    except FileNotFoundError:
        raise BackupNotFoundError('no such backup point: %s' % path) from None
    except (OSError, ValueError) as exc:
        raise BackupCorruptError('cannot read manifest %s: %s'
                                 % (path, exc)) from None
    if manifest.get('format') != BACKUP_FORMAT:
        raise BackupCorruptError('unsupported backup format in %s' % path)
    if not manifest.get('id') or not isinstance(manifest.get('entries'), list):
        raise BackupCorruptError('malformed backup manifest %s' % path)
    return manifest


def list_backups(backup_dir):
    """Return the ids of every completed backup point, oldest first.

    Only manifests published atomically after all blobs are durable are
    listed.  A backup that was interrupted (or is still running) has no
    manifest and is therefore invisible.
    """
    paths = _backup_paths(backup_dir)
    if not op.isdir(paths['points']):
        return []
    points = []
    for name in os.listdir(paths['points']):
        if not name.endswith('.point.json'):
            continue
        try:
            manifest = _read_manifest(op.join(paths['points'], name))
        except BackupCorruptError:
            continue
        points.append(manifest)
    points.sort(key=lambda m: (m.get('started_ns', 0), m['id']))
    return [item['id'] for item in points]


def list_backup_points(backup_dir):
    """Return :class:`BackupPoint` objects, oldest first."""
    points = []
    for point_id in list_backups(backup_dir):
        manifest = _read_manifest(_point_path(backup_dir, point_id))
        points.append(BackupPoint(manifest, backup_dir))
    return points


def _resolve_point(backup_dir, point):
    """Resolve ``point`` (id, BackupPoint, dict or None=latest)."""
    if point is None:
        ids = list_backups(backup_dir)
        if not ids:
            raise BackupNotFoundError(
                'backup directory %s contains no completed backup point'
                % op.abspath(os.fspath(backup_dir))
            )
        point_id = ids[-1]
    elif isinstance(point, BackupPoint):
        point_id = point.id
    elif isinstance(point, dict):
        point_id = point['id']
    else:
        point_id = os.fspath(point)
    path = _point_path(backup_dir, point_id)
    if not op.exists(path):
        raise BackupNotFoundError('no such completed backup point: %s'
                                  % point_id)
    return BackupPoint(_read_manifest(path), backup_dir)


# ------------------------------------------------------------- source access
def _shard_database_path(shard):
    return op.join(shard.directory, DBNAME)


def _readonly_link(source, target_dir, name):
    """Hard-link a value file into the staging directory.

    diskcache value files are immutable once published: an update writes a
    new randomly named file and deletes the old name, never modifies the
    bytes in place.  A hard link therefore freezes the exact snapshot bytes
    without copying them, and keeps the inode alive if a later write or cull
    removes the original name.
    """
    link = op.join(target_dir, name)
    try:
        os.link(source, link)
    except FileNotFoundError:
        # A concurrent cull/removal won the race even though the row was
        # still visible.  The caller retries from a fresh commit point.
        raise _SnapshotRetry(source) from None
    except OSError:
        # Different filesystem or hard links unsupported: copy instead
        # (still while holding the lock, so the source cannot vanish).
        try:
            shutil.copyfile(source, link)
        except FileNotFoundError:
            raise _SnapshotRetry(source) from None
    return link


def _staging_root(cache):
    return op.join(cache.coordinator.directory, STAGING_DIR)


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    return True


def _sweep_staging(cache):
    """Remove staging directories left behind by killed backup processes."""
    root = _staging_root(cache)
    if not op.isdir(root):
        return
    for name in os.listdir(root):
        path = op.join(root, name)
        if not name.startswith('snap-') or not op.isdir(path):
            continue
        try:
            pid = int(name.split('-', 2)[1])
        except (IndexError, ValueError):
            pid = None
        if pid is not None and pid != os.getpid() and not _pid_alive(pid):
            shutil.rmtree(path, ignore_errors=True)


def _sweep_partial_blobs(backup_dir, max_age=3600.0):
    """Remove stale ``.part`` temporaries from interrupted backup processes."""
    paths = _backup_paths(backup_dir)
    if not op.isdir(paths['tmp']):
        return
    cutoff = time.time() - max_age
    for name in os.listdir(paths['tmp']):
        path = op.join(paths['tmp'], name)
        try:
            if op.getmtime(path) < cutoff:
                os.unlink(path)
        except OSError:
            pass


def _snapshot_once(cache):
    """Capture one point-in-time view while the global lock is held.

    Returns ``(items, staging_dir)``.  Each item describes one key; large
    values are represented by a hard link in ``staging_dir/files`` and small
    values by an in-memory byte string.
    """
    staging_root = _staging_root(cache)
    os.makedirs(staging_root, exist_ok=True)
    staging_dir = tempfile.mkdtemp(
        prefix='snap-%d-' % os.getpid(), dir=staging_root
    )
    files_dir = op.join(staging_dir, 'files')
    os.makedirs(files_dir, exist_ok=True)
    items = []
    now = time.time()
    try:
        for shard in cache.fanout._shards:  # noqa: SLF001 - package internals
            con = sqlite3.connect(_shard_database_path(shard), timeout=60.0,
                                  isolation_level=None)
            con.execute('PRAGMA busy_timeout=60000')
            try:
                # One read transaction per shard pins a single WAL snapshot
                # while rows are read and files linked.  ``immediate`` takes
                # the shard's write lock for the duration: a plain reader may
                # be starved by a continuous stream of writers and then
                # observe a lost-file error mid-snapshot, while the global
                # lock already excludes every cooperating writer.
                con.execute('BEGIN IMMEDIATE')
                rows = con.execute(
                    'SELECT key, raw, expire_time, tag, mode, filename,'
                    ' value FROM Cache'
                ).fetchall()
                for index, row in enumerate(rows):
                    (db_key, raw, expire_time, tag, mode, filename,
                     db_value) = row
                    if expire_time is not None and expire_time <= now:
                        # Expired values are not part of the live cache view.
                        continue
                    item = {
                        'key': _encode_key(db_key, raw),
                        'mode': int(mode),
                        'tag': _encode_scalar(tag),
                        'inline': None,
                        'link': None,
                    }
                    if filename is not None:
                        source = op.join(shard.directory, filename)
                        link = _readonly_link(
                            source, files_dir, '%d-%d.val' % (id(shard), index)
                        )
                        item['link'] = link
                    else:
                        if mode == MODE_RAW:
                            if isinstance(db_value, (bytes, bytearray,
                                                     memoryview)):
                                item['inline'] = bytes(db_value)
                                item['raw_type'] = 'bytes'
                            elif isinstance(db_value, str):
                                item['inline'] = db_value.encode('utf-8')
                                item['raw_type'] = 'str'
                            elif isinstance(db_value, int):
                                item['inline'] = str(db_value).encode('ascii')
                                item['raw_type'] = 'int'
                            elif isinstance(db_value, float):
                                item['inline'] = repr(db_value).encode('ascii')
                                item['raw_type'] = 'float'
                            else:  # pragma: no cover - defensive
                                item['inline'] = pickle.dumps(db_value)
                                item['raw_type'] = 'pickle'
                        elif mode in (MODE_BINARY, MODE_TEXT, MODE_PICKLE):
                            item['inline'] = bytes(db_value)
                            item['raw_type'] = {
                                MODE_BINARY: 'bytes',
                                MODE_TEXT: 'text',
                                MODE_PICKLE: 'pickle',
                            }[mode]
                        else:  # pragma: no cover - defensive
                            raise BackupError('unknown diskcache value mode %r'
                                              % (mode,))
                    items.append(item)
                con.execute('ROLLBACK')
            finally:
                con.close()
    except BaseException:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    return items, staging_dir


def _capture_snapshot(cache):
    """Capture a snapshot, retrying if a concurrent cull invalidated it."""
    last_error = None
    for _attempt in range(_MAX_SNAPSHOT_ATTEMPTS):
        try:
            return _snapshot_once(cache)
        except _SnapshotRetry as exc:
            last_error = exc
            time.sleep(0.01)
    raise BackupError(
        'value file disappeared while snapshotting (source cache may be '
        'corrupt): %s' % (last_error,)
    )


# ------------------------------------------------------------- blob storage
def _hash_stream(handle):
    digest = hashlib.sha256()
    size = 0
    while True:
        chunk = handle.read(_CHUNK)
        if not chunk:
            break
        digest.update(chunk)
        size += len(chunk)
    return digest.hexdigest(), size


def _hash_file(path):
    with open(path, 'rb') as reader:
        return _hash_stream(reader)


def _publish_file(src_path, backup_dir, digest, expected_size):
    """Copy ``src_path`` to the content-addressed blob if not present."""
    final = _blob_path(backup_dir, digest)
    if op.exists(final):
        with contextlib.suppress(OSError):
            if op.getsize(final) == expected_size:
                return final
    os.makedirs(op.dirname(final), exist_ok=True)
    paths = _backup_paths(backup_dir)
    tmp_path = op.join(paths['tmp'], uuid.uuid4().hex + '.blob.part')
    try:
        with open(src_path, 'rb') as source, open(tmp_path, 'wb') as target:
            copied = 0
            half_done = False
            while True:
                chunk = source.read(_CHUNK)
                if not chunk:
                    break
                target.write(chunk)
                copied += len(chunk)
                if not half_done and expected_size >= (1 << 20) and \
                        copied >= expected_size * 3 // 4:
                    half_done = True
                    # The partial blob is durable but the manifest can never
                    # name it, so a crash here must leave the point invisible.
                    target.flush()
                    os.fsync(target.fileno())
                    _crash_if('partial_blob')
            target.flush()
            os.fsync(target.fileno())
        os.replace(tmp_path, final)
        _fsync_dir(op.dirname(final))
        _fsync_dir(paths['blobs'])
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise
    return final


def _publish_bytes(data, backup_dir, digest):
    final = _blob_path(backup_dir, digest)
    if op.exists(final):
        with contextlib.suppress(OSError):
            if op.getsize(final) == len(data):
                return final
    os.makedirs(op.dirname(final), exist_ok=True)
    paths = _backup_paths(backup_dir)
    tmp_path = op.join(paths['tmp'], uuid.uuid4().hex + '.blob.part')
    try:
        with open(tmp_path, 'wb') as target:
            target.write(data)
            target.flush()
            os.fsync(target.fileno())
        os.replace(tmp_path, final)
        _fsync_dir(op.dirname(final))
        _fsync_dir(paths['blobs'])
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise
    return final


def _item_payload(item):
    """Return ``(digest, size)`` for an item, publishing nothing yet."""
    if item['inline'] is not None:
        data = item['inline']
        return hashlib.sha256(data).hexdigest(), len(data)
    digest, size = _hash_file(item['link'])
    return digest, size


def _publish_item(item, backup_dir, digest, size):
    if item['inline'] is not None:
        _publish_bytes(item['inline'], backup_dir, digest)
    else:
        _publish_file(item['link'], backup_dir, digest, size)


def _materialize(cache, backup_dir, items, staging_dir, kind, base_id,
                 started_ns):
    """Publish all new blobs and then the point manifest."""
    paths = _ensure_backup_layout(backup_dir)
    entries = []
    seen = set()
    try:
        for item in items:
            digest, size = _item_payload(item)
            if item['key'] in seen:
                continue
            seen.add(item['key'])
            _publish_item(item, backup_dir, digest, size)
            entry = {
                'key': item['key'],
                'mode': item['mode'],
                'raw_type': item.get('raw_type', 'bytes'),
                'hash': digest,
                'size': size,
                # ``tag`` is optional; keep None out of the manifest for
                # compactness in the common case.
            }
            if item.get('tag') is not None:
                entry['tag'] = item['tag']
            entries.append(entry)
        # Stable key order makes manifests deterministic and easy to diff.
        entries.sort(key=lambda e: e['key'])
        point_id = '%020d-%s' % (started_ns, uuid.uuid4().hex[:12])
        finished = time.time()
        manifest = {
            'format': BACKUP_FORMAT,
            'id': point_id,
            'kind': kind,
            'started_at': started_ns / 1e9,
            'started_ns': started_ns,
            'finished_at': finished,
            'base': base_id,
            'shards': cache.fanout._count,  # noqa: SLF001
            'key_count': len(entries),
            'entries': entries,
        }
        _crash_if('before_manifest')
        _fsync_dir(paths['blobs'])
        _atomic_write_json(
            op.join(paths['points'], point_id + '.point.json'), manifest
        )
        return BackupPoint(manifest, backup_dir)
    finally:
        shutil.rmtree(staging_dir, ignore_errors=True)


# --------------------------------------------------------------- public API
def _latest_completed(backup_dir):
    ids = list_backups(backup_dir)
    return ids[-1] if ids else None


def _check_not_in_transaction(cache):
    txn = getattr(cache._thread_local, 'txn', None)  # noqa: SLF001
    if txn is not None:
        raise BackupBusyError(
            'a backup cannot be captured from inside an open transaction; '
            'commit or roll back the transaction first'
        )


def _create_backup(cache, backup_dir, kind, base=None):
    """Capture and publish one backup point (internal implementation)."""
    _check_not_in_transaction(cache)
    _ensure_backup_layout(backup_dir)
    _sweep_partial_blobs(backup_dir)
    _sweep_staging(cache)
    # The incremental base is the newest *completed* point at the moment this
    # backup starts.  Snapshotting does not use the base manifest: every
    # manifest is self-contained, so an older point that finishes later can
    # never be mistaken for this point's starting view.
    if kind == 'incremental' and base is None:
        base_id = _latest_completed(backup_dir)
    elif base is None:
        base_id = None
    elif isinstance(base, BackupPoint):
        base_id = base.id
    else:
        base_id = os.fspath(base)
        if not op.exists(_point_path(backup_dir, base_id)):
            raise BackupNotFoundError('no such completed backup point: %s'
                                      % base_id)
    started_ns = time.time_ns()
    with cache._lock:  # noqa: SLF001 - package internals
        if getattr(cache._thread_local, 'txn', None) is not None:
            # noqa: SLF001
            raise BackupBusyError(
                'a backup cannot be captured from inside an open transaction'
            )
        # Resolve transactions left by crashed processes and make sure no
        # other writer can be between two shard applications while the rows
        # are read.
        cache._recover()  # noqa: SLF001
        items, staging_dir = _capture_snapshot(cache)
    _crash_if('after_snapshot')
    return _materialize(cache, backup_dir, items, staging_dir, kind, base_id,
                        started_ns)


def backup_full(cache, backup_dir):
    """Create a full backup point of ``cache`` in ``backup_dir``.

    The whole live key set is recorded in a new, self-contained manifest and
    every value blob that is not already present in the backup directory is
    copied.  Writers on the shared cache may continue committing while the
    value bytes are read.

    :param cache: a :class:`~fanout_txn.TransactionalFanoutCache`
    :param str backup_dir: backup destination (may be on another disk)
    :return: the completed :class:`BackupPoint`
    """
    return _create_backup(cache, backup_dir, 'full')


def backup_incremental(cache, backup_dir, base=None):
    """Create an incremental backup point of ``cache`` in ``backup_dir``.

    Like :func:`backup_full`, the new point records the complete key set at
    its own start commit point.  On disk it only adds blobs whose bytes are
    not yet in the backup directory (unchanged values are shared by hash), so
    its net space cost is proportional to what changed, not to the cache
    size.

    :param cache: a :class:`~fanout_txn.TransactionalFanoutCache`
    :param str backup_dir: backup destination
    :param base: optional base point id/object to record in the manifest
    :return: the completed :class:`BackupPoint`
    """
    return _create_backup(cache, backup_dir, 'incremental', base=base)


# Convenience aliases used by some callers.
create_full_backup = backup_full
create_incremental_backup = backup_incremental
full_backup = backup_full
incremental_backup = backup_incremental


def backup(cache, backup_dir, incremental=False, base=None):
    """Create a full (default) or incremental backup point."""
    if incremental:
        return backup_incremental(cache, backup_dir, base=base)
    return backup_full(cache, backup_dir)


# ------------------------------------------------------------------- restore
def _decode_value(entry, data):
    raw_type = entry.get('raw_type', 'bytes')
    mode = entry.get('mode')
    if mode == MODE_TEXT or raw_type == 'text':
        return data.decode('utf-8')
    if mode == MODE_PICKLE or raw_type == 'pickle':
        return pickle.loads(data)
    if raw_type == 'bytes':
        return data
    if raw_type == 'str':
        return data.decode('utf-8')
    if raw_type == 'int':
        return int(data.decode('ascii'))
    if raw_type == 'float':
        return float(data.decode('ascii'))
    raise BackupCorruptError('unknown value encoding %r' % (raw_type,))


def _read_blob(backup_dir, entry):
    path = _blob_path(backup_dir, entry['hash'])
    try:
        with open(path, 'rb') as reader:
            data = reader.read()
    except FileNotFoundError:
        raise BackupCorruptError(
            'backup is missing blob %s' % entry['hash']
        ) from None
    if len(data) != entry['size']:
        raise BackupCorruptError(
            'blob %s has size %d, manifest says %d'
            % (entry['hash'], len(data), entry['size'])
        )
    actual = hashlib.sha256(data).hexdigest()
    if actual != entry['hash']:
        raise BackupCorruptError('blob %s is corrupt' % entry['hash'])
    return data


def _validate_manifest_blobs(backup_dir, manifest):
    for entry in manifest['entries']:
        _read_blob(backup_dir, entry)


def _restore_entries(cache, backup_dir, manifest):
    entries = manifest['entries']
    from .cache import TransactionalFanoutCache  # local import, no cycle

    if not isinstance(cache, TransactionalFanoutCache):
        for entry in entries:
            key = _decode_key(entry['key'])
            data = _read_blob(backup_dir, entry)
            value = _decode_value(entry, data)
            tag = _decode_scalar(entry.get('tag'))
            cache.set(key, value, tag=tag)
        return

    # Hold the global lock once: a restore is itself a sequence of ordinary
    # single-key writes, and no recovery (or crashed transaction) may run in
    # the middle of it.
    with cache._lock:  # noqa: SLF001
        cache._recover()  # noqa: SLF001
        for entry in entries:
            key = _decode_key(entry['key'])
            data = _read_blob(backup_dir, entry)
            value = _decode_value(entry, data)
            tag = _decode_scalar(entry.get('tag'))
            cache._fanout.set(key, value, tag=tag, retry=True)  # noqa: SLF001


def restore_backup(backup_dir, destination, point=None, overwrite=False,
                   shards=None):
    """Rebuild a cache directory from a completed backup point.

    The source cache is not needed: only ``backup_dir`` is read.  On return
    ``destination`` contains every key and exact value bytes of the selected
    point.  Keys deleted after the point are absent.

    :param str backup_dir: backup directory to read
    :param str destination: target cache directory (created if necessary)
    :param point: point id, :class:`BackupPoint`, or None for the newest
    :param bool overwrite: allow a non-empty destination (its keys are
        cleared first)
    :param int shards: shard count for the restored cache (defaults to the
        source cache's shard count stored in the manifest)
    :return: ``destination``
    """
    selected = _resolve_point(backup_dir, point)
    manifest = selected.manifest
    _validate_manifest_blobs(backup_dir, manifest)
    shard_count = int(shards or manifest.get('shards') or 8)

    dest = op.abspath(os.fspath(destination))
    destination_existed = op.exists(dest)
    # Always build in a private sibling directory and publish with a single
    # rename.  Growing a cache directory in place is not possible (a cache
    # creates its shards on open), and the rename gives the destination
    # all-or-nothing semantics.
    parent = op.dirname(dest)
    if parent:
        os.makedirs(parent, exist_ok=True)
    build_dir = tempfile.mkdtemp(prefix='.restore-', dir=parent or '.')
    if destination_existed:
        if not op.isdir(dest):
            shutil.rmtree(build_dir, ignore_errors=True)
            raise BackupTargetError('restore destination is not a directory: '
                                    '%s' % dest)
        if os.listdir(dest) and not overwrite:
            shutil.rmtree(build_dir, ignore_errors=True)
            raise BackupTargetError(
                'restore destination is not empty: %s (pass overwrite=True '
                'to replace its contents)' % dest
            )

    from .cache import TransactionalFanoutCache  # local import, no cycle

    cache = TransactionalFanoutCache(build_dir, shards=shard_count)
    try:
        _restore_entries(cache, backup_dir, manifest)
    except BaseException:
        cache.close()
        shutil.rmtree(build_dir, ignore_errors=True)
        raise
    cache.close()

    if destination_existed:
        # Swap the finished cache into place, keeping the previous contents
        # until the new directory is there.
        previous = dest + '.restore-old-' + uuid.uuid4().hex[:8]
        os.replace(dest, previous)
        try:
            os.replace(build_dir, dest)
        except BaseException:
            os.replace(previous, dest)
            shutil.rmtree(build_dir, ignore_errors=True)
            raise
        shutil.rmtree(previous, ignore_errors=True)
    else:
        os.replace(build_dir, dest)
    _fsync_dir(parent or '.')
    return dest


# Alias matching the wording used in operational run books.
restore = restore_backup


class BackupManager:
    """Small object-oriented facade over the module-level functions.

    >>> manager = BackupManager(cache, '/mnt/backup')  # doctest: +SKIP
    >>> full = manager.full()                          # doctest: +SKIP
    >>> incr = manager.incremental()                   # doctest: +SKIP
    >>> manager.restore(incr, '/tmp/restored')         # doctest: +SKIP
    """

    def __init__(self, cache, backup_dir):
        self.cache = cache
        self.backup_dir = backup_dir

    def full(self):
        """Create and return a full backup point."""
        return backup_full(self.cache, self.backup_dir)

    def incremental(self, base=None):
        """Create and return an incremental backup point."""
        return backup_incremental(self.cache, self.backup_dir, base=base)

    def list(self):
        """Return completed backup point ids, oldest first."""
        return list_backups(self.backup_dir)

    def points(self):
        """Return completed :class:`BackupPoint` objects, oldest first."""
        return list_backup_points(self.backup_dir)

    def restore(self, point=None, destination=None, overwrite=False):
        """Restore a point (newest by default) into ``destination``."""
        return restore_backup(
            self.backup_dir, destination, point=point, overwrite=overwrite
        )


# Short alias.
Manager = BackupManager
