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

## 全量 / 增量备份与按备份点重建

备份盘空间有限，值班员需要在源缓存持续被多个进程改写时另存一份数据，并且
能从备份目录里的任意一个**已完成**备份点重建该时点的全部键和字节。接口：

```python
from fanout_txn import TransactionalFanoutCache, restore_backup

cache = TransactionalFanoutCache('/data/cache', shards=8)

full = cache.backup_full('/mnt/backup')            # 全量备份点
...
incr = cache.backup_incremental('/mnt/backup')     # 后续增量备份点

cache.list_backups('/mnt/backup')                  # 已完成备份点 id（时间序）
for point in cache.list_backup_points('/mnt/backup'):
    print(point.id, point.kind, point.key_count)

# 在接触不到源缓存的机器上，仅凭备份目录重建任意一个备份点：
restore_backup('/mnt/backup', '/data/rebuild',
               point=incr.id)                      # 省略 point 则取最新
```

模块级函数 `fanout_txn.backup_full(cache, dir)`、`backup_incremental`、
`list_backups`、`list_backup_points`、`restore_backup` 与
`BackupManager(cache, dir)` 等价；`backup_incremental` 也可用
`base=<某个备份点>` 显式记录基准。`restore_backup(..., overwrite=True)`
用于覆盖非空目标目录，`shards=` 可指定重建缓存的分片数（默认沿用源缓存）。

### 一致性协议

快照只在**全局写锁**内取，且只占用元数据阶段，随后释放锁；真正的字节复制在
锁外进行，写入进程可继续提交事务：

1. 取全局锁（与事务、单键写共用同一把 `flock`）——因此不会看到事务只应用了
   一半的分片状态；
2. 先做协调器恢复：崩溃遗留的 `committed` 事务被重放到完整后态，`pending`
   事务被丢弃，缓存处于一个干净的完整提交点；
3. 对每个分片开启一个 SQLite 读事务，读出 `Cache` 行，并把行引用的值文件
   **硬链接**到缓存内的私有暂存目录（diskcache 的值文件一经写入即不可变，
   覆盖写会生成新文件名；硬链接保证后续 cull/删除不影响这份快照字节）；
4. 释放锁，之后在锁外读取暂存副本。

两份备份可以在不同提交点开始、交错完成：每份清单记录的是**它自己开始取快照
时**的完整视图（含全部键），而不是"基准清单 + 差异"。清单里的值以 SHA-256
内容寻址引用 `blobs/`；已存在的 blob 不会重写，所以后续备份的增量开销只与
实际变化的字节数成正比。

备份目录布局与原子性：

```
<backup-dir>/
├── blobs/<xx>/<sha256>          # 不可变、内容寻址的值字节
├── points/<point-id>.point.json # 每个已完成的备份点一份清单
└── tmp/                         # 仅备份进行中存在，可安全忽略
```

每个 blob 先写入 `tmp/`、fsync、再 rename 到最终名；全部 blob 落盘后才用
fsync + rename 原子发布清单。因此：

- 备份进程在任意时刻被 SIGKILL：没有清单，**该次备份不构成恢复点**，此前
  已完成的备份点不受影响；
- 有清单的备份点一定完整，可在没有源缓存的机器上重建；
- 清单列出该时点的**全部**键：两次备份之间被删除的键不会出现在后一份清单
  里，恢复到后一个备份点时该键缺失；
- 源缓存若在事务返回结果前退出（留下 `pending` 或部分应用的 `committed`
  日志），备份前会先恢复，所有此前已确认的事务都会保留；结果未知的事务在
  备份里要么全有、要么全无，与该备份点的源缓存一致。

清单里还会记录每个键的原始类型（`bytes` / `str` / `int` / `float` /
pickle 对象）、tag 和分片数，重建值保持字节级一致。为了拿到同一提交点，
快照阶段会短暂持锁；值字节的散列与复制都在锁外完成。

## 验证方式（可重复的进程中断场景）

测试不依赖第三方框架，使用标准库；worker 以 `python3 -I` 运行。

```bash
# 1) 主测试套件：真实 SIGKILL + 重开恢复 + 多进程并发 + 多线程 + 嵌套
python3 -I fanout_txn/tests/test_recovery.py

# 2) 备份套件：空间预算、删除、交错备份、崩溃备份、源缓存崩溃后备份
python3 -I fanout_txn/tests/test_backup.py

# 3) 对照实验：原生 FanoutCache.transact() 在同样中断点产生混合状态
python3 -I fanout_txn/tests/demo_plain_fanout_failure.py
```

备份套件 `test_backup.py` 覆盖：

- 64 个键（分布在全部 8 个分片上）全量备份后，一笔事务替换 2 个 1 MiB 值、
  删除 1 个键；第二次备份完成后整个备份目录净增 < 3 MiB（预算 6 MiB）；
- 两个备份点分别独立恢复到全新目录，未改动的 61 个键字节完全一致，被删除的
  键只在前一个备份点里存在；
- 两个备份交错开始（慢备份先取快照、后完成）：各自保留自己开始时的视图；
- 备份进行期间多个进程持续提交跨分片事务、另有进程做存储整理（cull）：
  每个完成的备份点里都不存在被拆开的半笔事务；
- 备份进程在三个持久化阶段被 SIGKILL：不发布新备份点，已有备份点照常恢复；
- 源缓存中一笔已确认事务只应用了部分分片就被杀死：重开后备份仍包含全部已
  确认事务，该崩溃事务要么全有要么全无；
- 非空目标目录需 `overwrite=True`，未知备份点 id 被拒绝。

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
