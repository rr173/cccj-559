"""
DiskCache API Reference
=======================

The :doc:`tutorial` provides a helpful walkthrough of most methods.
"""

from .core import (
    DEFAULT_SETTINGS,
    ENOVAL,
    EVICTION_POLICY,
    UNKNOWN,
    Cache,
    Disk,
    EmptyDirWarning,
    JSONDisk,
    Timeout,
    UnknownFileWarning,
)
from .fanout import FanoutCache
from .online import (
    MigrationBusy,
    MigrationError,
    OnlineFanoutCache,
    OnlineShardError,
    switch_shards,
)
from .persistent import Deque, Index
from .recipes import (
    Averager,
    BoundedSemaphore,
    Lock,
    RLock,
    barrier,
    memoize_stampede,
    throttle,
)
from .rescue import (
    Credential,
    ReadTransaction,
    RescueCache,
    RescueCacheError,
    RescueCacheTimeout,
    RescueConflictError,
    UnknownCredentialError,
    ValueTooLargeError,
)

__all__ = [
    'Averager',
    'BoundedSemaphore',
    'Cache',
    'Credential',
    'DEFAULT_SETTINGS',
    'Deque',
    'Disk',
    'ENOVAL',
    'EVICTION_POLICY',
    'EmptyDirWarning',
    'FanoutCache',
    'Index',
    'JSONDisk',
    'Lock',
    'MigrationBusy',
    'MigrationError',
    'OnlineFanoutCache',
    'OnlineShardError',
    'RLock',
    'ReadTransaction',
    'RescueCache',
    'RescueCacheError',
    'RescueCacheTimeout',
    'RescueConflictError',
    'Timeout',
    'UNKNOWN',
    'UnknownCredentialError',
    'UnknownFileWarning',
    'ValueTooLargeError',
    'barrier',
    'memoize_stampede',
    'switch_shards',
    'throttle',
]

try:
    from .djangocache import DjangoCache  # noqa

    __all__.append('DjangoCache')
except Exception:  # pylint: disable=broad-except  # pragma: no cover
    # Django not installed or not setup so ignore.
    pass

__title__ = 'diskcache'
__version__ = '5.6.3'
__build__ = 0x050603
__author__ = 'Grant Jenks'
__license__ = 'Apache 2.0'
__copyright__ = 'Copyright 2016-2023 Grant Jenks'
