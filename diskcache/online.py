"""Online shard-count migration for a shared :class:`~diskcache.FanoutCache`.

The normal :class:`diskcache.FanoutCache` chooses ``000``/``001``/...
directories from ``hash(key) % shards``.  Changing ``shards`` therefore changes
the location of every key whose residue changes.  This module adds a small
coordination layer on top of DiskCache:

* :class:`OnlineFanoutCache` is a drop-in, process-safe facade for a shared
  directory.  Every data operation takes a shared barrier lease; a layout
  switch takes the matching exclusive lease.
* :func:`switch_shards` copies the committed logical rows (including their
  value files, expiry and tags) into a new shard layout, validates the copy,
  and atomically publishes a new layout generation.
* Other long-lived :class:`OnlineFanoutCache` instances discover the new
  generation on their next operation and reopen the conventional shard
  directories.

Rows are copied by logical ``(key, raw)`` identity.  The destination
``rowid`` is never copied, so two different keys which happen to have the same
local record number in different layouts can never be joined or confused.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import time
import uuid
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

from .core import ENOVAL, Disk, Timeout
from .fanout import FanoutCache

LAYOUT_FORMAT = 'diskcache.online-layout/1'
META_DIRNAME = '.online-shards'
META_FILENAME = 'layout.json'
BARRIER_FILENAME = 'barrier.lock'
COORDINATOR_FILENAME = 'coordinator.lock'
JOURNAL_FILENAME = 'journal.json'
STAGING_DIRNAME = 'staging'
BACKUPS_DIRNAME = 'backups'

BATCH_SIZE = 500
DEFAULT_RETRY_SECONDS = 30.0

_TRANSIENT_SQLITE_MESSAGES = ('database is locked', 'database table is locked', 'disk i/o')


class OnlineShardError(RuntimeError):
    """Base class for online shard layout errors."""


class MigrationError(OnlineShardError):
    """Migration could not be completed; the previous layout remains active."""


class MigrationBusy(OnlineShardError):
    """Another migration is in progress."""


def state_directory(directory: os.PathLike | str) -> str:
    """Return the private coordination directory inside ``directory``."""

    return os.path.join(os.fspath(directory), META_DIRNAME)


def metadata_path(directory: os.PathLike | str) -> str:
    """Return the layout metadata path."""

    return os.path.join(state_directory(directory), META_FILENAME)


def barrier_path(directory: os.PathLike | str) -> str:
    """Return the operation-barrier lock path."""

    return os.path.join(state_directory(directory), BARRIER_FILENAME)


def coordinator_path(directory: os.PathLike | str) -> str:
    """Return the migration-coordinator lock path."""

    return os.path.join(state_directory(directory), COORDINATOR_FILENAME)


def journal_path(directory: os.PathLike | str) -> str:
    """Return the migration journal path."""

    return os.path.join(state_directory(directory), JOURNAL_FILENAME)


@contextlib.contextmanager
def _flock(path: str, exclusive: bool, timeout: Optional[float] = None):
    """Acquire an advisory ``flock`` lock, retrying interrupted syscalls."""

    os.makedirs(os.path.dirname(path), exist_ok=True)
    handle = open(path, 'a+b')
    deadline = None if timeout is None else time.monotonic() + timeout
    flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH

    try:
        while True:
            try:
                fcntl.flock(handle.fileno(), flags)
                break
            except InterruptedError:
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError('timed out waiting for %s' % path) from None
        try:
            yield handle
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def _fsync_directory(path: str) -> None:
    """Best-effort fsync of a directory so renames are durable."""

    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        # Some filesystems do not support directory fsync.  The atomic rename
        # and lock protocol still provide process coordination.
        pass
    finally:
        os.close(descriptor)


def _read_json(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, 'r', encoding='utf-8') as reader:
            value = json.load(reader)
    except FileNotFoundError:
        return None
    if not isinstance(value, dict):
        raise MigrationError('invalid JSON document in %s' % path)
    return value


def _write_json_atomic(path: str, value: Dict[str, Any]) -> None:
    directory = os.path.dirname(path)
    os.makedirs(directory, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix='.%s.' % os.path.basename(path), suffix='.tmp', dir=directory
    )
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as writer:
            json.dump(value, writer, indent=2, sort_keys=True)
            writer.write('\n')
            writer.flush()
            os.fsync(writer.fileno())
        os.replace(temporary_name, path)
        _fsync_directory(directory)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary_name)
        raise


def _read_layout(directory: str) -> Optional[Dict[str, Any]]:
    meta = _read_json(metadata_path(directory))
    if meta is None:
        return None
    if meta.get('format') != LAYOUT_FORMAT:
        raise MigrationError('unsupported layout metadata format: %r' % meta.get('format'))
    shards = meta.get('shards')
    generation = meta.get('generation')
    if not isinstance(shards, int) or shards < 1:
        raise MigrationError('invalid shard count in layout metadata: %r' % (shards,))
    if not isinstance(generation, int) or generation < 1:
        raise MigrationError('invalid generation in layout metadata: %r' % (generation,))
    meta['shards'] = shards
    meta['generation'] = generation
    return meta


def _write_layout(directory: str, meta: Dict[str, Any]) -> None:
    _write_json_atomic(metadata_path(directory), meta)


def _detect_existing_shard_count(directory: str) -> int:
    """Detect a conventional ``NNN/cache.db`` Fanout layout adopted before.

    The maximum index plus one is used rather than the number of directories
    so a partially created index still yields the configured count.
    """

    highest = -1
    pattern = re.compile(r'^(\d{3})$')
    try:
        names = os.listdir(directory)
    except FileNotFoundError:
        return 0
    for name in names:
        match = pattern.match(name)
        if match is None:
            continue
        if os.path.isfile(os.path.join(directory, name, 'cache.db')):
            highest = max(highest, int(match.group(1)))
    return highest + 1


def _build_router(
    directory: str,
    shards: int,
    timeout: float,
    disk: Optional[type[Disk]],
    settings: Dict[str, Any],
) -> FanoutCache:
    return FanoutCache(
        directory=directory,
        shards=int(shards),
        timeout=timeout,
        disk=disk or Disk,
        **dict(settings),
    )


def _is_retryable_error(error: BaseException) -> bool:
    if isinstance(error, Timeout):
        return True
    if isinstance(error, sqlite3.OperationalError):
        message = str(error).lower()
        return any(term in message for term in _TRANSIENT_SQLITE_MESSAGES)
    return False


def _call_with_retry(
    function: Callable[..., Any],
    *args: Any,
    retry_seconds: float = DEFAULT_RETRY_SECONDS,
    **kwargs: Any,
) -> Any:
    """Call a DiskCache operation, retrying transient SQLite lock errors."""

    deadline = time.monotonic() + max(0.0, retry_seconds)
    delay = 0.002
    while True:
        try:
            return function(*args, **kwargs)
        except Exception as error:  # noqa: BLE001 - classify and maybe retry
            if not _is_retryable_error(error) or time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 2.0, 0.05)


class OnlineFanoutCache:
    """A :class:`FanoutCache` facade with coordinated online shard switches.

    The constructor accepts the same core arguments as
    :class:`diskcache.FanoutCache`.  ``shards`` is used only when the shared
    directory is opened for the first time.  Once ``layout.json`` exists, all
    instances in every process follow its authoritative shard count.
    """

    def __init__(
        self,
        directory: Optional[str] = None,
        shards: int = 2,
        timeout: float = 0.010,
        disk: type[Disk] = Disk,
        retry_seconds: float = DEFAULT_RETRY_SECONDS,
        **settings: Any,
    ):
        if directory is None:
            directory = tempfile.mkdtemp(prefix='diskcache-online-')
        self._directory = os.path.abspath(
            os.path.expandvars(os.path.expanduser(str(directory)))
        )
        self._requested_shards = int(shards)
        self._timeout = float(timeout)
        self._disk = disk or Disk
        self._settings: Dict[str, Any] = dict(settings)
        self._retry_seconds = float(retry_seconds)
        self._reload_lock = threading.RLock()
        self._meta: Optional[Dict[str, Any]] = None
        self._router: Optional[FanoutCache] = None
        self._generation = 0
        self._initialize()

    # -- construction and layout discovery ---------------------------------

    def _router_arguments(self) -> Dict[str, Any]:
        return {
            'timeout': self._timeout,
            'disk': self._disk,
            **self._settings,
        }

    def _initialize(self) -> None:
        os.makedirs(state_directory(self._directory), exist_ok=True)
        with _flock(coordinator_path(self._directory), exclusive=True):
            meta = _read_layout(self._directory)
            if meta is None:
                initial_shards = (
                    _detect_existing_shard_count(self._directory) or self._requested_shards
                )
                router = _build_router(
                    self._directory,
                    initial_shards,
                    self._timeout,
                    self._disk,
                    self._settings,
                )
                meta = {
                    'format': LAYOUT_FORMAT,
                    'generation': 1,
                    'shards': initial_shards,
                    'state': 'active',
                    'migration_id': None,
                    'created_at': time.time(),
                    'updated_at': time.time(),
                }
                _write_layout(self._directory, meta)
            else:
                router = _build_router(
                    self._directory,
                    meta['shards'],
                    self._timeout,
                    self._disk,
                    self._settings,
                )

            self._meta = meta
            self._router = router
            self._generation = meta['generation']

    def _sync_layout(self) -> FanoutCache:
        """Return the current router, reloading if another process switched."""

        meta = _read_layout(self._directory)
        if meta is None:
            raise OnlineShardError(
                'missing layout metadata in %s' % metadata_path(self._directory)
            )

        current = self._router
        assert current is not None
        if (
            meta['generation'] == self._generation
            and meta['shards'] == self._meta['shards'] if self._meta else False
        ):
            return current

        with self._reload_lock:
            meta = _read_layout(self._directory)
            if meta is None:
                raise OnlineShardError(
                    'missing layout metadata in %s' % metadata_path(self._directory)
                )
            if (
                meta['generation'] == self._generation
                and self._meta is not None
                and meta['shards'] == self._meta['shards']
            ):
                return self._router

            router = _build_router(
                self._directory,
                meta['shards'],
                self._timeout,
                self._disk,
                self._settings,
            )
            old_router = self._router
            self._router = router
            self._meta = meta
            self._generation = meta['generation']
            if old_router is not None:
                # Closing in this thread closes this thread's SQLite
                # connections.  Idle connections in other threads are released
                # when those threads leave the old router snapshot.
                with contextlib.suppress(Exception):
                    old_router.close()
            return router

    @contextlib.contextmanager
    def _barrier(self) -> Iterable[None]:
        with _flock(barrier_path(self._directory), exclusive=False):
            self._sync_layout()
            yield

    def _route(self, key: Any) -> Tuple[FanoutCache, Any]:
        router = self._sync_layout()
        index = router._hash(key) % router._count
        return router, router._shards[index]

    def _invoke(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        return _call_with_retry(
            function, *args, retry_seconds=self._retry_seconds, **kwargs
        )

    # -- public properties --------------------------------------------------

    @property
    def directory(self) -> str:
        """Shared cache directory."""

        return self._directory

    @property
    def shards(self) -> int:
        """Authoritative active shard count, refreshing from shared metadata."""

        self._sync_layout()
        assert self._meta is not None
        return self._meta['shards']

    @property
    def generation(self) -> int:
        """Layout generation; incremented by every successful switch."""

        self._sync_layout()
        return self._generation

    @property
    def timeout(self) -> float:
        """SQLite connection timeout used for routers created by this facade."""

        return self._timeout

    @property
    def disk(self) -> type[Disk]:
        """Disk class used by routers created by this facade."""

        return self._disk

    def reload(self) -> None:
        """Close and reopen the router from the current shared metadata."""

        with self._reload_lock:
            self._generation = -1
            self._sync_layout()

    def layout_info(self) -> Dict[str, Any]:
        """Return a copy of the authoritative layout metadata."""

        self._sync_layout()
        assert self._meta is not None
        return dict(self._meta)

    def switch_shards(
        self,
        shards: int,
        *,
        progress: Optional[Callable[[str, int, int, str], None]] = None,
    ) -> Dict[str, Any]:
        """Switch this shared directory to ``shards`` and reload this facade."""

        meta = switch_shards(
            self._directory,
            shards,
            timeout=self._timeout,
            disk=self._disk,
            settings=self._settings,
            progress=progress,
        )
        self.reload()
        return meta

    # -- key/value API (compatible with FanoutCache) ------------------------

    def set(
        self,
        key: Any,
        value: Any,
        expire: Optional[float] = None,
        read: bool = False,
        tag: Optional[str] = None,
        retry: bool = True,
    ) -> bool:
        """Set a key/value item using the active layout."""

        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.set, key, value, expire, read, tag, retry)

    def __setitem__(self, key: Any, value: Any) -> None:
        with self._barrier():
            _, shard = self._route(key)
            self._invoke(shard.__setitem__, key, value)

    def get(
        self,
        key: Any,
        default: Any = None,
        read: bool = False,
        expire_time: bool = False,
        tag: bool = False,
        retry: bool = True,
    ) -> Any:
        """Get a key/value item using the active layout."""

        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(
                shard.get, key, default, read, expire_time, tag, retry
            )

    def __getitem__(self, key: Any) -> Any:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.__getitem__, key)

    def read(self, key: Any) -> Any:
        """Return an open binary file handle for a file-backed value."""

        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.read, key, False)

    def __contains__(self, key: Any) -> bool:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.__contains__, key)

    def touch(self, key: Any, expire: Optional[float] = None, retry: bool = True) -> bool:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.touch, key, expire, retry)

    def add(
        self,
        key: Any,
        value: Any,
        expire: Optional[float] = None,
        read: bool = False,
        tag: Optional[str] = None,
        retry: bool = True,
    ) -> bool:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.add, key, value, expire, read, tag, retry)

    def incr(
        self,
        key: Any,
        delta: int = 1,
        default: Optional[int] = 0,
        retry: bool = True,
    ) -> Optional[int]:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.incr, key, delta, default, retry)

    def decr(
        self,
        key: Any,
        delta: int = 1,
        default: Optional[int] = 0,
        retry: bool = True,
    ) -> Optional[int]:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.decr, key, delta, default, retry)

    def pop(
        self,
        key: Any,
        default: Any = None,
        expire_time: bool = False,
        tag: bool = False,
        retry: bool = True,
    ) -> Any:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(
                shard.pop, key, default, expire_time, tag, retry
            )

    def delete(self, key: Any, retry: bool = True) -> bool:
        with self._barrier():
            _, shard = self._route(key)
            return self._invoke(shard.delete, key, retry)

    def __delitem__(self, key: Any) -> None:
        with self._barrier():
            _, shard = self._route(key)
            self._invoke(shard.__delitem__, key)

    # -- transactions and iteration ----------------------------------------

    @contextlib.contextmanager
    def transact(self, retry: bool = True) -> Iterable[None]:
        """Lock every shard in the active layout for a multi-key transaction."""

        with self._barrier():
            router = self._sync_layout()
            with router.transact(retry=retry):
                yield

    def __iter__(self):
        with self._barrier():
            router = self._sync_layout()
            yield from iter(router)

    def __reversed__(self):
        with self._barrier():
            router = self._sync_layout()
            yield from reversed(router)

    def __len__(self) -> int:
        with self._barrier():
            router = self._sync_layout()
            return len(router)

    # -- aggregate and maintenance API --------------------------------------

    def check(self, fix: bool = False, retry: bool = True):
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.check, fix, retry)

    def expire(self, retry: bool = True) -> int:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.expire, retry=retry)

    def create_tag_index(self) -> None:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.create_tag_index)

    def drop_tag_index(self) -> None:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.drop_tag_index)

    def evict(self, tag: str, retry: bool = True) -> int:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.evict, tag, retry=retry)

    def cull(self, retry: bool = True) -> int:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.cull, retry=retry)

    def clear(self, retry: bool = True) -> int:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.clear, retry=retry)

    def stats(self, enable: bool = True, reset: bool = False):
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.stats, enable, reset)

    def volume(self) -> int:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.volume)

    def reset(self, key: str, value: Any = ENOVAL) -> Any:
        with self._barrier():
            router = self._sync_layout()
            return self._invoke(router.reset, key, value)

    def cache(self, name: str, timeout: float = 60, disk: type[Disk] = None, **settings: Any):
        router = self._router
        return router.cache(name, timeout=timeout, disk=disk if disk is not None else self._disk, **settings)

    def deque(self, name: str, maxlen: Optional[int] = None):
        router = self._router
        return router.deque(name, maxlen=maxlen)

    def index(self, name: str):
        router = self._router
        return router.index(name)

    def close(self) -> None:
        with self._reload_lock:
            if self._router is not None:
                self._router.close()

    def __enter__(self) -> 'OnlineFanoutCache':
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __getattr__(self, name: str) -> Any:
        # Delegate read-only FanoutCache settings such as ``statistics``.
        router = self.__dict__.get('_router')
        if router is not None:
            return getattr(router, name)
        raise AttributeError(name)


# ---------------------------------------------------------------------------
# Standalone coordinated migration
# ---------------------------------------------------------------------------


def _progress(
    callback: Optional[Callable[[str, int, int, str], None]],
    phase: str,
    current: int,
    total: int,
    message: str = '',
) -> None:
    if callback is not None:
        callback(phase, current, total, message)


def _insert_rows(dest_shard: Any, rows: Iterable[Tuple[Any, ...]]) -> None:
    insert_sql = (
        'INSERT INTO Cache ('
        ' key, raw, store_time, expire_time, access_time, access_count,'
        ' tag, size, mode, filename, value'
        ') VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
    )
    connection = dest_shard._con
    connection.execute('BEGIN')
    try:
        connection.executemany(insert_sql, list(rows))
        connection.execute('COMMIT')
    except BaseException:
        with contextlib.suppress(sqlite3.Error):
            connection.execute('ROLLBACK')
        raise


def _copy_layout(
    directory: str,
    source_shards: int,
    staging_root: str,
    target_shards: int,
    timeout: float,
    disk: Optional[type[Disk]],
    settings: Dict[str, Any],
    progress: Optional[Callable[[str, int, int, str], None]],
) -> int:
    source = _build_router(directory, source_shards, timeout, disk, settings)
    target = _build_router(staging_root, target_shards, timeout, disk, settings)
    copied = 0
    try:
        for source_index, source_shard in enumerate(source._shards):
            last_rowid = 0
            while True:
                rows = source_shard._sql(
                    'SELECT rowid, key, raw, store_time, expire_time,'
                    ' access_time, access_count, tag, size, mode,'
                    ' filename, value'
                    ' FROM Cache WHERE rowid > ? ORDER BY rowid LIMIT ?',
                    (last_rowid, BATCH_SIZE),
                ).fetchall()
                if not rows:
                    break

                last_rowid = int(rows[-1][0])
                groups: Dict[int, list] = {index: [] for index in range(target_shards)}

                for row in rows:
                    (
                        _rowid,
                        db_key,
                        raw,
                        store_time,
                        expire_time,
                        access_time,
                        access_count,
                        tag,
                        size,
                        mode,
                        filename,
                        db_value,
                    ) = row

                    # Recover the logical key and route it exactly as
                    # FanoutCache will after publication.  Destination rowid
                    # is intentionally omitted from the INSERT below.
                    logical_key = source_shard.disk.get(db_key, raw)
                    destination_index = target._hash(logical_key) % target_shards
                    destination_shard = target._shards[destination_index]

                    if filename is not None:
                        source_file = os.path.join(source_shard.directory, filename)
                        destination_file = os.path.join(destination_shard.directory, filename)
                        os.makedirs(os.path.dirname(destination_file), exist_ok=True)
                        shutil.copy2(source_file, destination_file)

                    groups[destination_index].append(
                        (
                            db_key,
                            raw,
                            store_time,
                            expire_time,
                            access_time,
                            access_count,
                            tag,
                            size,
                            mode,
                            filename,
                            db_value,
                        )
                    )

                for destination_index, insert_rows in groups.items():
                    if insert_rows:
                        _insert_rows(target._shards[destination_index], insert_rows)

                copied += len(rows)
                _progress(
                    progress,
                    'copy',
                    copied,
                    -1,
                    'source shard %d/%d' % (source_index + 1, source_shards),
                )

        # Preserve an explicitly enabled tag index.  Data tags themselves are
        # copied regardless of this index.
        source_tag_index = any(
            bool(shard.reset('tag_index')) for shard in source._shards
        )
        if source_tag_index:
            for destination_shard in target._shards:
                destination_shard.create_tag_index()

        source_count = sum(
            int(shard._sql('SELECT COUNT(*) FROM Cache').fetchone()[0])
            for shard in source._shards
        )
        target_count = sum(
            int(shard._sql('SELECT COUNT(*) FROM Cache').fetchone()[0])
            for shard in target._shards
        )
        if source_count != target_count:
            raise MigrationError(
                'row count mismatch after copy: source=%d target=%d'
                % (source_count, target_count)
            )

        warnings = []
        for destination_shard in target._shards:
            warnings.extend(destination_shard.check(fix=False, retry=True))
        if warnings:
            messages = '; '.join(str(getattr(warning, 'message', warning)) for warning in warnings[:10])
            raise MigrationError('target consistency check failed: %s' % messages)

        for destination_shard in target._shards:
            with contextlib.suppress(sqlite3.Error):
                destination_shard._sql('PRAGMA wal_checkpoint(TRUNCATE)')

        _progress(progress, 'validated', copied, source_count, 'row count and checks passed')
        return copied
    finally:
        with contextlib.suppress(Exception):
            source.close()
        with contextlib.suppress(Exception):
            target.close()


def _write_journal(directory: str, journal: Dict[str, Any]) -> None:
    _write_json_atomic(journal_path(directory), journal)


def _remove_path(path: str) -> None:
    if os.path.isdir(path) and not os.path.islink(path):
        shutil.rmtree(path, ignore_errors=True)
    else:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)


def _recover_journal(directory: str, meta: Optional[Dict[str, Any]]) -> None:
    journal = _read_json(journal_path(directory))
    if journal is None:
        return

    migration_id = journal.get('migration_id')
    if (
        meta is not None
        and meta.get('migration_id') == migration_id
        and meta.get('generation') == journal.get('target_generation')
        and meta.get('shards') == journal.get('target_shards')
    ):
        _remove_path(str(journal.get('backup_root', '')))
        _remove_path(str(journal.get('stage_root', '')))
        with contextlib.suppress(FileNotFoundError):
            os.unlink(journal_path(directory))
        return

    status = journal.get('status')
    root = directory
    source_shards = int(journal['source_shards'])
    target_shards = int(journal['target_shards'])
    backup_root = str(journal['backup_root'])
    stage_root = str(journal['stage_root'])

    if status in ('moving_target',):
        # All old directories had been moved to backup before target moves.
        for index in range(target_shards):
            active = os.path.join(root, '%03d' % index)
            staged = os.path.join(stage_root, '%03d' % index)
            if os.path.isdir(active) and not os.path.exists(staged):
                os.makedirs(os.path.dirname(staged), exist_ok=True)
                os.rename(active, staged)

    for index in range(source_shards):
        backup = os.path.join(backup_root, '%03d' % index)
        active = os.path.join(root, '%03d' % index)
        if os.path.isdir(backup) and not os.path.exists(active):
            os.makedirs(root, exist_ok=True)
            os.rename(backup, active)

    with contextlib.suppress(FileNotFoundError):
        os.unlink(journal_path(directory))
    _remove_path(stage_root)
    _remove_path(backup_root)


def _swap_layout(
    directory: str,
    meta: Dict[str, Any],
    target_shards: int,
    stage_root: str,
    backup_root: str,
    migration_id: str,
) -> Dict[str, Any]:
    source_shards = int(meta['shards'])
    next_generation = int(meta['generation']) + 1
    journal = {
        'format': LAYOUT_FORMAT,
        'migration_id': migration_id,
        'status': 'prepared',
        'source_generation': meta['generation'],
        'target_generation': next_generation,
        'source_shards': source_shards,
        'target_shards': target_shards,
        'stage_root': stage_root,
        'backup_root': backup_root,
    }
    _write_journal(directory, journal)

    journal['status'] = 'moving_old'
    _write_journal(directory, journal)
    os.makedirs(backup_root, exist_ok=True)
    for index in range(source_shards):
        active = os.path.join(directory, '%03d' % index)
        backup = os.path.join(backup_root, '%03d' % index)
        if os.path.isdir(active):
            os.rename(active, backup)
    _fsync_directory(directory)
    _fsync_directory(backup_root)

    journal['status'] = 'moving_target'
    _write_journal(directory, journal)
    for index in range(target_shards):
        staged = os.path.join(stage_root, '%03d' % index)
        active = os.path.join(directory, '%03d' % index)
        if not os.path.isdir(staged):
            raise MigrationError('missing staged shard directory: %s' % staged)
        os.rename(staged, active)
    _fsync_directory(directory)

    new_meta = dict(meta)
    new_meta.update(
        {
            'generation': next_generation,
            'shards': target_shards,
            'state': 'active',
            'migration_id': migration_id,
            'updated_at': time.time(),
        }
    )
    _write_layout(directory, new_meta)

    journal['status'] = 'committed'
    _write_journal(directory, journal)
    return new_meta


def switch_shards(
    directory: os.PathLike | str,
    shards: int,
    *,
    timeout: float = 0.010,
    disk: Optional[type[Disk]] = None,
    settings: Optional[Dict[str, Any]] = None,
    progress: Optional[Callable[[str, int, int, str], None]] = None,
) -> Dict[str, Any]:
    """Coordinated online switch of a shared FanoutCache directory.

    This function can be called from an administrative process or from one of
    the service processes.  It coordinates with :class:`OnlineFanoutCache`
    instances in all processes using advisory file locks.

    :param directory: shared DiskCache directory
    :param shards: requested new shard count (positive integer)
    :param timeout: SQLite timeout for migration's temporary routers
    :param disk: Disk subclass used by the existing cache
    :param settings: extra FanoutCache/Cache settings used when rebuilding
        routers (for example ``disk_min_file_size`` or ``tag_index``)
    :param progress: optional callback ``(phase, current, total, message)``
    :return: the new authoritative layout metadata
    """

    target_shards = int(shards)
    if target_shards < 1:
        raise ValueError('shards must be a positive integer')

    directory = os.path.abspath(os.path.expandvars(os.path.expanduser(os.fspath(directory))))
    disk = disk or Disk
    settings = dict(settings or {})
    state = state_directory(directory)
    os.makedirs(state, exist_ok=True)

    with _flock(coordinator_path(directory), exclusive=True):
        meta = _read_layout(directory)
        if meta is None:
            detected = _detect_existing_shard_count(directory)
            initial_shards = detected or 2
            # Adopt a conventional directory without moving its data.  The
            # next explicit switch performs the real layout migration.
            meta = {
                'format': LAYOUT_FORMAT,
                'generation': 1,
                'shards': initial_shards,
                'state': 'active',
                'migration_id': None,
                'created_at': time.time(),
                'updated_at': time.time(),
            }
            _write_layout(directory, meta)

        if meta['shards'] == target_shards:
            _progress(progress, 'noop', 0, target_shards, 'already using %d shards' % target_shards)
            return meta

        # The barrier is the read/write barrier for all facade operations.
        # Holding it exclusive makes the copy and directory swap a quiet,
        # globally ordered transition; ordinary requests wait and retry rather
        # than observing a half-migrated layout.
        with _flock(barrier_path(directory), exclusive=True):
            _recover_journal(directory, _read_layout(directory))
            meta = _read_layout(directory) or meta
            if meta['shards'] == target_shards:
                return meta

            migration_id = '%s-%s' % (
                time.strftime('%Y%m%d%H%M%S'),
                uuid.uuid4().hex[:10],
            )
            migration_root = os.path.join(state, STAGING_DIRNAME, migration_id)
            stage_root = os.path.join(migration_root, 'layout')
            backup_root = os.path.join(state, BACKUPS_DIRNAME, migration_id)
            os.makedirs(stage_root, exist_ok=False)

            _progress(progress, 'start', 0, target_shards, 'migration %s' % migration_id)
            try:
                copied = _copy_layout(
                    directory=directory,
                    source_shards=meta['shards'],
                    staging_root=stage_root,
                    target_shards=target_shards,
                    timeout=timeout,
                    disk=disk,
                    settings=settings,
                    progress=progress,
                )
                new_meta = _swap_layout(
                    directory=directory,
                    meta=meta,
                    target_shards=target_shards,
                    stage_root=stage_root,
                    backup_root=backup_root,
                    migration_id=migration_id,
                )
                _progress(
                    progress,
                    'committed',
                    copied,
                    copied,
                    'active layout generation %d with %d shards'
                    % (new_meta['generation'], target_shards),
                )
            except BaseException:
                # Best-effort rollback if the swap itself failed.  A journal
                # left behind is also recovered by the next switch.
                _recover_journal(directory, _read_layout(directory))
                _remove_path(migration_root)
                _remove_path(backup_root)
                raise

        # Cleanup the redundant old tree after the barrier is released so
        # request threads are not delayed by many unlinks.  The old tree is
        # private coordination state and is never used by the new layout.
        _remove_path(backup_root)
        _remove_path(migration_root)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(journal_path(directory))

        return _read_layout(directory) or new_meta


def main(argv: Optional[list[str]] = None) -> int:
    """Command-line entry point: ``python -m diskcache.online DIR SHARDS``."""

    import argparse

    parser = argparse.ArgumentParser(description='Switch a shared DiskCache Fanout layout online.')
    parser.add_argument('directory', help='shared cache directory')
    parser.add_argument('shards', type=int, help='target number of shards')
    parser.add_argument('--timeout', type=float, default=10.0, help='SQLite timeout in seconds')
    args = parser.parse_args(argv)

    result = switch_shards(args.directory, args.shards, timeout=args.timeout)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
