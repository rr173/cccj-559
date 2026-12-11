# fanout_txn —— 可恢复的 diskcache 跨分片事务

`diskcache.FanoutCache.transact()` 只会依次进入各个分片自己的 SQLite
事务，并在 `with` 块退出时让各分片**独立提交**。进程若在两个分片提交之间
被强制结束（SIGKILL / 掉电），重开缓存就会看到同一笔事务只有一部分键生效，
依赖这些键的索引、汇总随之损坏，且没有任何机制能修复。

本包在不修改 diskcache 的前提下，为 `FanoutCache` 增加一层**事务协调器**，
让跨分片更新具备可恢复的全有或全无语义。单键操作与普通缓存读写行为保持
不变，磁盘目录布局与原生 `FanoutCache` 完全兼容。

## 保证

对于通过 `TransactionalFanoutCache.transact()` 提交的事务：

1. **调用方收到成功（`with` 块正常退出）后**，无论之后进程怎么死，重开缓存
   一定能看到事务中的**全部**变更。
2. **调用方收到失败（块内抛异常）后**，重开缓存**不会留下事务的任何一部分**。
3. **进程在结果返回前被强制结束**（调用方无从得知结果），重开后的缓存只能是
   完整的事务前态或完整的事务后态，**绝不出现混合状态**。
4. 上述保证在**多个进程并发执行事务**时成立；其他进程已经确认的事务不会被
   回滚，也不会被并入错误的事务。
5. 单键 `set/delete/get`、`cache[key]`、tag、过期时间等普通缓存行为继续可用。

## 架构与恢复协议

```
<cache-dir>/
├── 000/ ... 007/          # 原生 FanoutCache 分片（每个一个 SQLite 库）
└── fanout-txn/
    ├── coordinator.db     # 事务意图日志（独立 SQLite，DELETE 日志 + FULL 同步）
    └── write.lock         # fcntl.flock 跨进程全局写锁
```

每个跨分片事务在持有全局写锁期间经历以下**持久化**阶段：

| 阶段 | 协调器日志状态 | 分片状态 |
|------|----------------|----------|
| 1. 写完整意图（键、值、tag、绝对过期时间、分片号），fsync | `pending` | 未触碰 |
| 2. 调用方事务体执行（写操作只在内存缓冲） | `pending` | 未触碰 |
| 3. 提交决定落盘，fsync | `committed` | 未触碰 |
| 4. 按分片逐个应用，每个分片各自 durable commit | `committed` | 逐步生效 |
| 5. 删除日志行 | （无记录） | 全部生效 |

恢复（打开缓存、或任何写操作取锁时自动执行）：

- 残留 `pending` 行 → 提交决定从未持久化，**删除日志，保持事务前态**。
  调用方不可能收到过成功。
- 残留 `committed` 行 → 按日志中记录的原始顺序**幂等重放**（`set` 覆盖、
  `delete` 忽略缺失键），完成后删除日志，缓存到达完整事务后态。已经完成的
  分片被重复应用也无害。

### 为什么并发事务不会被串改

- 所有写操作（含单键写）都通过同一把 `fcntl.flock` 跨进程锁串行化；
  进程被 SIGKILL 时内核自动释放 flock。
- 恢复与活动事务互斥：新事务在创建自己的 `pending` 行**之前**先完成恢复，
  因此恢复要么在某事务开始前结束、要么在它整体结束后运行，绝不会把后来已
  确认事务的写入当作旧事务的一部分回滚。
- 分片路由使用 diskcache 自带的 `Disk.hash`（基于 `zlib.adler32`，跨进程
  稳定，不依赖 Python 随机化的内建 `hash`），重放时能精确还原键所属分片。
- 协调器库使用回滚日志模式与 `synchronous=FULL`，每个阶段转换都 fsync，
  SIGKILL 后 SQLite 自身保证原子可见。

## Python 调用接口

```python
from fanout_txn import TransactionalFanoutCache

cache = TransactionalFanoutCache('/path/to/cache', shards=8)

# 跨分片事务
with cache.transact() as txn:
    txn.set('tile:0:1', value, expire=3600, tag='zoom-12')
    txn.set('tile:1:0', other_value)
    txn.set('index:tile-set', {'tiles': ['tile:0:1', 'tile:1:0']})
    txn.set('totals:bytes', 12345)
    txn.delete('tile:old')

# 事务内读：直接读已提交的持久态（缓冲写在提交前不可见）
with cache.transact() as txn:
    current = txn.get('totals:bytes', default=0)
    txn.set('totals:bytes', current + 10)

# 单键操作与原生 FanoutCache 一致（内部自动加全局锁并先做恢复）
cache.set('single-key', 1)
cache['another'] = b'raw-bytes'
cache.delete('single-key')
cache.get('another')

# 嵌套事务：内层并入外层，只有最外层提交/回滚
with cache.transact():
    cache.set('a', 1)
    with cache.transact():
        cache.set('b', 2)
```

要点：

- `txn.set(key, value, expire=None, tag=None)` / `txn.delete(key)` 缓冲写操作；
  值支持任意可 pickle 对象，`bytes` 按原始字节存储。
- `expire` 是相对秒数，但**绝对过期时间在事务开始时就固化进日志**，崩溃恢复
  延迟重放不会缩短或延长键的寿命。
- 事务体内抛异常 → 缓冲写全部不生效，意图日志被丢弃。
- 事务句柄 `txn` 提供 `set / delete / get / __getitem__ / __contains__ /
  read`；跨分片原子性以这组操作表达（瓦片写入、索引/汇总更新、删除都在其中）。
  diskcache 的 `incr/decr/add/pop/touch` 未在事务句柄上暴露——需要计数语义时
  在事务内 `get` 后 `set` 回新值即可，整个读改写仍在同一可恢复事务内。
- 完整示例见 `examples/usage_example.py`。

## 验证方式（可重复的进程中断场景）

测试不依赖第三方框架，使用标准库；worker 以 `python3 -I` 运行。

```bash
# 1) 主测试套件：真实 SIGKILL + 重开恢复 + 多进程并发 + 多线程 + 嵌套
python3 -I fanout_txn/tests/test_recovery.py

# 2) 对照实验：原生 FanoutCache.transact() 在同样中断点产生混合状态
python3 -I fanout_txn/tests/demo_plain_fanout_failure.py
```

主套件覆盖的中断点（事务覆盖 5 个分片）：

- 意图日志 fsync 后、提交决定前被 SIGKILL → 重开为事务前态；
- 提交标记 fsync 后、任何分片应用前硬退出 → 重开放大为完整事务后态；
- **第 1 个分片提交后、第 2 个分片提交前被 SIGKILL** → 重开为完整后态；
- 若干分片提交后被 SIGKILL（多个位置）→ 重开只能是完整前态或完整后态；
- 另一进程的已确认并发事务在恢复后仍然完整，tag 不丢、不被并入崩溃事务；
- 恢复后缓存继续读写、新事务正常；
- 重复「杀死—重开」循环，每轮结束日志为空、状态合法。

父进程通过状态文件观察 worker 的持久化检查点，并在检查点处发送真正的
SIGKILL（worker 在检查点主动挂起以留出确定性窗口），因此中断位置可精确
复现，而不是靠随机 sleep 碰运气。

对照实验的典型输出：

```
plain FanoutCache state after SIGKILL between shard commits:
  tile-aaa  -> committed-value
  tile-bbb  -> <missing>
  tile-ccc  -> committed-value
  tile-ddd  -> <missing>

MIXED STATE: ['tile-aaa', 'tile-ccc'] committed, ['tile-bbb', 'tile-ddd'] lost, ...
```

## 设计取舍

- **写吞吐换正确性**：所有写操作经一把全局锁串行化。读操作不加锁，可与事务
  并发。栅格瓦片批处理这类「短事务、重读取」的负载受影响很小。
- **协调器是额外的一个小 SQLite 库**，每笔事务多两次 fsync（意图、提交标记）。
- 分片本身仍使用 diskcache 默认的 WAL；事务的崩溃安全性由独立协调器
  （DELETE + FULL）保证，不依赖分片 WAL 的检查点时机。
- 若分片应用阶段发生持续的基础设施级 I/O 错误，已落盘的 `committed` 日志会
  保留到下次打开时继续重放；此时提交调用会收到异常而不是被静默吞掉。
