.. _online-shard-switch:

Online Shard Layout Switching
=============================

``diskcache.FanoutCache`` places a key in directory ``NNN`` using
``hash(key) % shards``.  Opening the same directory with a different shard
count therefore changes the physical location selected for many keys.  The
``diskcache.online`` module adds a coordinated, process-safe migration layer
for two or more independent service processes sharing one directory.

The public facade is :class:`diskcache.OnlineFanoutCache`.  It has the same
core key/value methods as :class:`~diskcache.FanoutCache`, but each operation
checks the authoritative layout generation stored in
``.online-shards/layout.json``.  A layout switch takes an exclusive barrier
lease; ordinary operations hold compatible shared leases.  Consequently, a
switch is globally ordered: operations already in flight finish, new
operations wait for the publication point, and every process reopens the new
conventional ``000``, ``001``, ... directories on its next operation.

Basic service integration
--------------------------

Replace the shared ``FanoutCache`` constructor with ``OnlineFanoutCache``::

    from diskcache import OnlineFanoutCache

    cache = OnlineFanoutCache(
        directory="/var/lib/grid-service/cache",
        shards=2,          # Used only when the directory is first adopted.
        timeout=30.0,
        # disk=MyDisk,      # Pass the same Disk subclass and settings used
        # disk_min_file_size=..., tag_index=True, ...
    )

    cache.set("grid:result:123", result, tag="grid")
    value = cache.get("grid:result:123")

The ``shards`` argument is not authoritative after ``.online-shards/layout.json``
exists.  If another instance switches the directory, a restarted or long-lived
instance follows the persisted generation and shard count.

Switching from one service instance
-----------------------------------

Call the method on any one ``OnlineFanoutCache`` instance::

    result = cache.switch_shards(4)
    print(result["generation"], result["shards"])  # e.g. 2 4

    # Later, while the services are still serving traffic:
    result = cache.switch_shards(2)

Other service processes do not need to be restarted.  Their next
``get``/``set``/``delete``/``transact`` call observes the new metadata and
reloads its router.  The calling instance reloads immediately.

An administrative process can also invoke the standalone function without
holding a cache object::

    from diskcache import switch_shards

    switch_shards(
        "/var/lib/grid-service/cache",
        4,
        timeout=30.0,
        disk=MyDisk,                 # Optional; defaults to diskcache.Disk
        settings={"disk_min_file_size": 32768, "tag_index": 1},
        progress=lambda phase, done, total, message: print(phase, done, message),
    )

The equivalent command line is::

    python -m diskcache.online /var/lib/grid-service/cache 4 --timeout 30

Two-process HTTP example
------------------------

The repository includes a stdlib-only JSON service and an acceptance driver:

* ``examples/online_shard_service.py`` exposes ``/cache`` and
  ``/admin/switch``.
* ``examples/online_shard_switch_check.py`` starts two independent service
  processes, runs concurrent readers/writers against both, switches
  ``2 -> 4`` through the first service and ``4 -> 2`` through the second, and
  verifies every confirmed key on both instances afterward.

Run the acceptance check with::

    python examples/online_shard_switch_check.py \
        --duration 14 \
        --switch-at 3 \
        --switch-back-at 9 \
        --seed-count 240 \
        --clients 2

A manual two-terminal deployment looks like::

    python examples/online_shard_service.py --directory /tmp/shared-grid --port 18081 --shards 2
    python examples/online_shard_service.py --directory /tmp/shared-grid --port 18082 --shards 2

    curl -X POST http://127.0.0.1:18081/admin/switch \
        -H 'Content-Type: application/json' -d '{"shards": 4}'

    curl -X POST http://127.0.0.1:18082/admin/switch \
        -H 'Content-Type: application/json' -d '{"shards": 2}'

Migration semantics
-------------------

1. A coordinator lock serializes migration requests.
2. All facade operations acquire a shared barrier lease for the duration of
   the cache call.  The migration acquires the exclusive barrier, so no
   operation can observe or write a half-switched layout.  Requests block
   briefly and are retried internally for transient SQLite locks; they do not
   receive a layout-related miss.
3. Rows are copied by logical ``(key, raw)`` identity.  Key serialization,
   tags, absolute expiry times, inline values and file-backed value files are
   preserved.  Destination ``rowid`` values are assigned anew; the source
   record number is never used as the destination identity.  Thus two keys
   that happen to share a local ``rowid`` in different shard layouts cannot
   be crossed.
4. The copied layout is checked by row counts and
   :meth:`diskcache.Cache.check`.
5. Conventional shard directories are swapped into ``NNN`` names and
   ``layout.json`` is atomically replaced.  The metadata generation is the
   commit point.
6. Waiting operations acquire the barrier after publication, reload the router
   for the new shard count, and continue.  Writes completed before the barrier
   are included in the copy; writes issued after publication go to the new
   layout.
7. A migration journal and atomic metadata allow a crashed switch to be rolled
   back or recognized as committed on the next switch.

Operational requirements
------------------------

* All service processes sharing the directory must use
  :class:`OnlineFanoutCache` (or another client that honors the same barrier
  and metadata).  A process still using a stock ``FanoutCache`` with a fixed
  shard count would bypass the coordination protocol.
* Use the same ``Disk`` subclass and serialization/settings in every service
  and in standalone migration calls.  Settings that change on an existing
  cache, such as ``tag_index``, are handled by the migration where applicable.
* The coordination locks use ``fcntl.flock`` and are intended for local
  POSIX filesystems (the same deployment assumption as DiskCache's
  multi-process SQLite/WAL sharing).
* The switch uses a short global barrier rather than a long-running dual-write
  phase.  For very large caches, size the request/client timeouts above the
  copy duration; ordinary requests wait instead of failing.
* Auxiliary ``cache(name)``, ``deque(name)`` and ``index(name)`` stores live
  under separate ``cache/``, ``deque/`` and ``index/`` directories and are not
  part of the shard-count migration.

Tests
-----

Run the focused unit tests with::

    PYTHONPATH=. python -m unittest tests.test_online_shard -v

The HTTP two-process acceptance script is the end-to-end check for the exact
two-instance, concurrent-request scenario described in the task.
