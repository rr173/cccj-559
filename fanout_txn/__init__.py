"""Recoverable cross-shard transactions for diskcache.FanoutCache.

The package wraps :class:`diskcache.FanoutCache` with a durable transaction
coordinator so that updates spanning more than one shard have all-or-nothing
semantics even when the operating system kills the process in the middle of
the commit.

Public entry points:

* :class:`TransactionalFanoutCache` -- cache wrapper with ``transact()``
* :class:`Transaction` -- handle yielded by ``transact()``
* :class:`LockTimeout` -- raised when the global write lock cannot be acquired
"""

from .cache import Transaction, TransactionalFanoutCache
from .lock import LockTimeout, ProcessLock

__all__ = [
    'Transaction',
    'TransactionalFanoutCache',
    'ProcessLock',
    'LockTimeout',
]

__version__ = '1.0.0'
