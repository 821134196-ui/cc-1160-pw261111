# pointwise-delivery

持久订阅投递子系统：**重叠规则合并内部扫描，但各订阅确认进度独立**。
纯 Python 标准库实现（3.11+），无外部依赖。

## 需求与实现对照

| 需求 | 实现方式 | 验证 |
| --- | --- | --- |
| 两条重叠规则合并内部扫描 | 合并到同一 group，共享一个字节偏移游标，一次物理扫描在内存扇出给组内全部订阅 | `SharedVsIndependentReadTests` |
| 各自确认进度独立 | 每订阅独立回执：`hwm`（连续确认高水位）+ `acked`（乱序确认集合）+ `pending`（在途集合），ack 只改自己的状态 | `IndependentAckTests` |
| 取消一条，另一条不少收 | 只删该订阅的规则与回执；共享游标不动；最后一个成员退出才回收组 | `test_remove_one_other_does_not_miss_or_duplicate` |
| 重新添加不默认补送旧债 | 新订阅默认 `position="now"`，`start_seq = tail_seq + 1`，游标定位日志尾 | `test_readd_does_not_backfill_old_debt` |
| 合并写一半退出，恢复后仍有积压 | 合并是多记录 WAL 事务（`merge_begin`/`merge_attach*`/`group_remove`），无 COMMIT 整体回滚；崩溃注入点 `crash_point="mid"` | `test_crash_mid_merge_rolls_back_keeps_backlog` |
| 持久规则 / 共享游标 / 独立回执 | 全部状态变化以 WAL 记录持久化，周期快照 + 崩溃安全的截断协议 | `test_checkpoint_then_wal_replay`、撕裂尾测试 |

## 目录结构

```
pubsub/
  framing.py    长度前缀 + CRC32 帧；尾部半帧识别与截断
  eventlog.py   只追加事件日志（seq 单调，字节偏移游标，撕裂尾自愈）
  journal.py    WAL 事务（BEGIN/rec/COMMIT）+ 原子快照，未提交事务恢复时丢弃
  metrics.py    ReadCounter：物理帧数 / 观察次数 / 重放读数
  engine.py     SubscriptionEngine：规则、group 合并、pump 扫描、ack 回执
tests/          13 个 unittest 用例
examples/demo.py        完整故事线演示
benchmark/compare_scans.py  共享 vs 独立扫描的量化对比
```

## 核心不变量

1. **游标与投递同事务**：每轮 pump 把 `deliver*` 与 `scan_advance` 写在同一个 WAL
   事务。崩溃在 COMMIT 前 → 整轮回滚，重开后从旧游标重扫，游标不可能越过
   未投递的消息。
2. **at-least-once + 三重去重**：扇出时依次按 `start_seq`、`hwm/acked`、`pending`
   过滤。物理重读允许发生（合并追赶、崩溃重扫），但逻辑层绝不重复投递。
3. **合并游标取「最早未确认消息」位置**：组游标在扫描时会推进到日志尾（被过滤
   器跳过的事件也会越过），所以真正代表旧账的是成员 `pending` 的最小 seq。
   已确认部分连物理重读都不需要。
4. **回执只进不改共享状态**：ack 只操作本订阅的三个集合，并就地压缩 `acked`
   （连续段并入 hwm）。

## 崩溃与恢复语义

- 每个写帧都 `flush + fsync`；进程崩溃后重开，两个日志先做**撕裂尾截断**
  （长度不足或 CRC 不符的尾帧丢弃，文件中间损坏才报 `CorruptLog`）。
- WAL 重放只认完整 `BEGIN…rec…COMMIT` 事务；写了一半的事务天然没有 COMMIT，
  连同撕裂帧一起丢弃，内存状态保持在崩溃前最后一个已提交事务。
- 快照协议：先写 `wal_end=旧长度` 的快照 → fsync 截断 WAL → 再写 `wal_end=0`
  的快照原子替换。任何一步崩溃，最坏结果是多一次 WAL 重放，不丢事务、不重复
  apply。读取计数器随快照持久，重开后累计。
- 恢复范围 = 各订阅自己的 `pending`：`redeliver_pending()` 按 seq 随机读在途
   消息（计入 `redelivery_reads`），与组内成员数量无关。

## 共享扫描 vs 独立扫描（benchmark/compare_scans.py）

同一确定性事件流（200 条事件、两条全量重叠订阅、B 确认节奏为 A 的一半、
第 160 条后的扫描事务注入一次崩溃）：

| 形态 | 物理帧读取 | 观察次数 | 恢复重放 | 组数 |
| --- | ---: | ---: | ---: | ---: |
| independent（各自游标） | 400 | 400 | 100 | 2 |
| shared-start（起步即合并） | 200 | 400 | 100 | 1 |
| shared-late（第 80 条后中途合并） | 305 | 470 | 100 | 1 |

**重复读取量**

- 独立扫描下重叠区域被两个游标各读一遍：200 事件 × 2 = 400 物理帧。
- 起步即合并：重叠区物理上只读一遍，**省 50% 物理 I/O**；观察次数仍是 400
  （事件数 × 订阅数）——共享省的是 I/O，扇出与回执语义不变。
- 中途合并：额外 105 帧是 B 的追赶重读（合并点 80 回退到 B 最早未确认位置），
  全部被 `hwm/acked/pending` 去重，**逻辑投递零重复、零丢失**（脚本内置
  正确性预言逐条校验）。
- 崩溃那一轮未提交事务的物理重读：独立形态 20 帧（两组各 10），共享形态 10 帧。

**恢复范围**

- 三种形态的 `redelivery_reads` 都是 100，恰好等于 B 的在途未确认消息数。
- 恢复成本由**各订阅独立回执**决定，共享游标既不放大也不缩小它；共享扫描
  只减少了未提交扫描事务那部分的物理重读。

## 运行

```bash
python3 -m unittest discover -s tests -v   # 13 个用例
python3 examples/demo.py                   # 端到端故事线
python3 benchmark/compare_scans.py         # 量化对比
```

## 主要 API

```python
eng = SubscriptionEngine("/path/to/data")
eng.add_subscription("A", {"topic": "order", "keys": ["eu"]})  # 默认 now
eng.add_subscription("B", filter_, position={"start_seq": 1})   # 显式起点
eng.merge_groups("A", "B", crash_point=None)  # 重叠过滤器才能合并
eng.pump(crash_point=None)                    # 共享扫描 + 投递，返回 {sub: [seq]}
eng.ack("A", seq)                             # 幂等，只影响本订阅
eng.redeliver_pending("A")                    # 重放在途消息（恢复范围）
eng.remove_subscription("A")
eng.checkpoint()                              # 快照 + WAL 截断
eng.stats()
```
