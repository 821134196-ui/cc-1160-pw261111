"""端到端测试：共享扫描、独立回执、取消/重添、合并中途崩溃、恢复范围。"""

import os
import shutil
import tempfile
import unittest

from pubsub import EventLog, InjectedCrash, SubscriptionEngine


def make_engine():
    d = tempfile.mkdtemp(prefix="pd-test-")
    return d, SubscriptionEngine(d)


def append_n(engine, n, topic="t", keys=None):
    for i in range(n):
        engine.log.append({"topic": topic, "keys": keys or ["k"], "n": i})


def expected_matches(engine, sub_id):
    """按过滤器与 start_seq 推算该订阅应收的全部 seq（正确性预言）。"""
    m = engine.state["subs"][sub_id]
    out = []
    for ev in engine.log.scan(0):
        if ev.seq >= m["start_seq"] and engine._match(m["filter"], ev.data):
            out.append(ev.seq)
    return out


class DeliveryAndAckTests(unittest.TestCase):
    def setUp(self):
        self.dir, self.engine = make_engine()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_basic_delivery_and_ack_compaction(self):
        self.engine.add_subscription("A", {"topic": "t"})
        append_n(self.engine, 5)
        got = self.engine.pump()
        self.assertEqual(got["A"], [1, 2, 3, 4, 5])
        self.assertEqual(self.engine.get_pending("A"), [1, 2, 3, 4, 5])

        # 乱序确认：2,1,3 后 hwm 应推进到 3，acked 集合被压缩为空。
        self.engine.ack("A", 2)
        self.engine.ack("A", 1)
        self.engine.ack("A", 3)
        m = self.engine.state["subs"]["A"]
        self.assertEqual(m["hwm"], 3)
        self.assertEqual(m["acked"], [])
        self.assertEqual(m["pending"], [4, 5])

        # 幂等：重复 ack 不报错、不改变状态。
        self.engine.ack("A", 2)
        self.assertEqual(self.engine.hwm("A"), 3)

    def test_filtering(self):
        self.engine.add_subscription("A", {"topic": "t", "keys": ["x"]})
        self.engine.log.append({"topic": "t", "keys": ["x"]})  # 1 命中
        self.engine.log.append({"topic": "t", "keys": ["y"]})  # 2 不命中
        self.engine.log.append({"topic": "u", "keys": ["x"]})  # 3 不命中
        got = self.engine.pump()
        self.assertEqual(got["A"], [1])


class IndependentAckTests(unittest.TestCase):
    def setUp(self):
        self.dir, self.engine = make_engine()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_ack_progress_is_independent(self):
        self.engine.add_subscription("A", {"topic": "t"})
        self.engine.add_subscription("B", {"topic": "t"})
        self.engine.merge_groups("A", "B")  # 从头共享一个组
        append_n(self.engine, 6)
        self.engine.pump()

        # A 全部确认，B 一条不确认。
        for seq in range(1, 7):
            self.engine.ack("A", seq)
        self.assertEqual(self.engine.get_backlog("A"), 0)
        self.assertEqual(self.engine.get_backlog("B"), 6)
        self.assertEqual(self.engine.get_pending("B"), [1, 2, 3, 4, 5, 6])

        # B 的重放只读自己的在途消息。
        redelivered = self.engine.redeliver_pending("B")
        self.assertEqual([e.seq for e in redelivered], [1, 2, 3, 4, 5, 6])
        self.assertEqual(self.engine.counter.redelivery_reads, 6)


class SharedVsIndependentReadTests(unittest.TestCase):
    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _build(self, shared):
        self.dir = tempfile.mkdtemp(prefix="pd-read-")
        eng = SubscriptionEngine(self.dir)
        eng.add_subscription("A", {"topic": "t"})
        eng.add_subscription("B", {"topic": "t"})
        if shared:
            eng.merge_groups("A", "B")
        append_n(eng, 10)
        eng.pump()
        return eng

    def test_shared_scan_reads_each_frame_once(self):
        eng = self._build(shared=True)
        r = eng.counter.snapshot()
        self.assertEqual(r["physical_frames"], 10)      # 重叠区域物理只读一遍
        self.assertEqual(r["observations"], 20)         # 两个订阅各观察一次
        self.assertEqual(eng.group_of("A"), eng.group_of("B"))

    def test_independent_scan_doubles_physical_reads(self):
        eng = self._build(shared=False)
        r = eng.counter.snapshot()
        self.assertEqual(r["physical_frames"], 20)      # 两条游标各扫一遍
        self.assertEqual(r["observations"], 20)
        self.assertNotEqual(eng.group_of("A"), eng.group_of("B"))


class MergeCatchupTests(unittest.TestCase):
    def setUp(self):
        self.dir, self.engine = make_engine()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_late_merge_catchup_no_duplicate_delivery(self):
        # A、B 独立起步；A 跑得快并已确认，B 落后。
        self.engine.add_subscription("A", {"topic": "t"})
        self.engine.add_subscription("B", {"topic": "t"})
        append_n(self.engine, 6)
        self.engine.pump()
        for seq in range(1, 7):
            self.engine.ack("A", seq)
        self.engine.ack("B", 1)
        self.engine.ack("B", 2)
        # B 落后：独立扫描下 B 已读过 1..6，但只确认了 1,2。

        reads_before = self.engine.counter.physical_frames
        gid = self.engine.merge_groups("A", "B")
        # 共享游标回退到「最早未确认消息」（B 的事件 3）的偏移，
        # 已确认的 1,2 连物理重读都不需要。
        self.assertEqual(
            self.engine.state["groups"][gid]["cursor"],
            self.engine.log.offset_of(3),
        )

        append_n(self.engine, 4)  # 事件 7..10
        got = self.engine.pump()
        reread = self.engine.counter.physical_frames - reads_before

        # 物理重读量 = 未确认旧帧 3..6 + 新帧 7..10，共 8 帧。
        self.assertEqual(reread, 8)
        # 独立扫描在同一窗口下两个组各扫 10 帧 = 20 帧物理读取。
        # B 的 3..6 此前已投递且仍在途，重扫按 pending 去重，不重复投递；
        # 1,2 已确认，按 hwm 去重。本轮新投递只有 7..10。
        self.assertEqual(got["B"], [7, 8, 9, 10])
        # 但 B 的完整未确认积压仍是 3..10，一条不少。
        self.assertEqual(self.engine.get_pending("B"),
                         [3, 4, 5, 6, 7, 8, 9, 10])
        # A 对 1..6 全部已确认，只收到 7..10。
        self.assertEqual(got["A"], [7, 8, 9, 10])
        # 最终状态满足正确性预言。
        for sub in ("A", "B"):
            self.assertEqual(
                sorted(self.engine.get_pending(sub)),
                [s for s in expected_matches(self.engine, sub)
                 if s > self.engine.hwm(sub)],
            )


class RemoveAndReaddTests(unittest.TestCase):
    def setUp(self):
        self.dir, self.engine = make_engine()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_remove_one_other_does_not_miss_or_duplicate(self):
        self.engine.add_subscription("A", {"topic": "t"})
        self.engine.add_subscription("B", {"topic": "t"})
        self.engine.merge_groups("A", "B")
        append_n(self.engine, 4)
        self.engine.pump()
        for seq in range(1, 5):
            self.engine.ack("A", seq)
        self.engine.ack("B", 1)

        gid = self.engine.group_of("B")
        self.engine.remove_subscription("A")
        # 组仍在（B 还在），游标未动。
        self.assertIn(gid, self.engine.state["groups"])
        self.assertEqual(self.engine.group_members(gid), ["B"])

        append_n(self.engine, 3)  # 5,6,7
        got = self.engine.pump()
        self.assertEqual(got["B"], [5, 6, 7])              # 不少收
        self.assertEqual(self.engine.get_pending("B"), [2, 3, 4, 5, 6, 7])
        self.assertNotIn("A", self.engine.subscription_ids())

        # 最后一个成员退出，组被回收。
        self.engine.remove_subscription("B")
        self.assertEqual(self.engine.state["groups"], {})

    def test_readd_does_not_backfill_old_debt(self):
        self.engine.add_subscription("A", {"topic": "t"})
        append_n(self.engine, 5)
        self.engine.pump()
        for seq in range(1, 6):
            self.engine.ack("A", seq)
        self.engine.remove_subscription("A")

        # 同名重新添加：默认 now，旧债不补。
        self.engine.add_subscription("A", {"topic": "t"})
        self.assertEqual(self.engine.pump(), {})
        append_n(self.engine, 1)  # 事件 6
        got = self.engine.pump()
        self.assertEqual(got["A"], [6])


class CrashRecoveryTests(unittest.TestCase):
    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_crash_mid_merge_rolls_back_keeps_backlog(self):
        self.dir = tempfile.mkdtemp(prefix="pd-crash-")
        eng = SubscriptionEngine(self.dir)
        eng.add_subscription("A", {"topic": "t"})
        eng.add_subscription("B", {"topic": "t"})
        append_n(eng, 5)
        eng.pump()
        backlog_before = {s: eng.get_pending(s) for s in ("A", "B")}

        with self.assertRaises(InjectedCrash):
            eng.merge_groups("A", "B", crash_point="mid")

        # 重开：合并事务整体回滚，两条订阅仍独立，积压原样保留。
        eng2 = SubscriptionEngine(self.dir)
        self.assertNotEqual(eng2.group_of("A"), eng2.group_of("B"))
        for s in ("A", "B"):
            self.assertEqual(eng2.get_pending(s), backlog_before[s])
        # 合并可以干净地重试，重试后不丢消息。
        eng2.merge_groups("A", "B")
        append_n(eng2, 3)  # 6,7,8
        eng2.pump()
        for sub in ("A", "B"):
            self.assertEqual(
                sorted(eng2.get_pending(sub)), expected_matches(eng2, sub)
            )

    def test_crash_mid_pump_rolls_back_cursor_and_deliveries(self):
        self.dir = tempfile.mkdtemp(prefix="pd-crash-")
        eng = SubscriptionEngine(self.dir)
        eng.add_subscription("A", {"topic": "t"})
        append_n(eng, 5)

        # 场景 1：COMMIT 前崩溃，游标与投递全部回滚。
        with self.assertRaises(InjectedCrash):
            eng.pump(crash_point="commit")
        eng = SubscriptionEngine(self.dir)
        gid = eng.group_of("A")
        self.assertEqual(eng.state["groups"][gid]["cursor"], 0)
        self.assertEqual(eng.get_pending("A"), [])
        got = eng.pump()
        self.assertEqual(got["A"], [1, 2, 3, 4, 5])  # 重扫重投，不缺不重

        # 场景 2：部分 deliver 帧已写、事务未提交（mid），同样整体回滚。
        eng.ack("A", 1)
        eng.ack("A", 2)
        append_n(eng, 3)  # 6,7,8
        with self.assertRaises(InjectedCrash):
            eng.pump(crash_point="mid")
        eng = SubscriptionEngine(self.dir)
        self.assertEqual(eng.get_pending("A"), [3, 4, 5])
        got = eng.pump()
        # 3,4,5 已在 pending（去重），本轮只新投 6,7,8。
        self.assertEqual(got["A"], [6, 7, 8])
        self.assertEqual(eng.get_pending("A"), [3, 4, 5, 6, 7, 8])

        # 恢复范围：重放在途 = pending 大小，逐帧随机读。
        red = eng.redeliver_pending("A")
        self.assertEqual(len(red), 6)
        self.assertEqual(eng.counter.redelivery_reads, 6)

    def test_checkpoint_then_wal_replay(self):
        self.dir = tempfile.mkdtemp(prefix="pd-cp-")
        eng = SubscriptionEngine(self.dir)
        eng.add_subscription("A", {"topic": "t"})
        append_n(eng, 4)
        eng.pump()
        eng.ack("A", 1)
        eng.checkpoint()
        self.assertEqual(os.path.getsize(eng.journal.wal_path), 0)

        # 快照之后的新事务走 WAL 重放。
        append_n(eng, 2)  # 5,6
        eng.pump()
        eng2 = SubscriptionEngine(self.dir)
        self.assertEqual(eng2.hwm("A"), 1)
        self.assertEqual(eng2.get_pending("A"), [2, 3, 4, 5, 6])

    def test_read_counter_persists_through_snapshot(self):
        self.dir = tempfile.mkdtemp(prefix="pd-cp-count-")
        eng = SubscriptionEngine(self.dir)
        eng.add_subscription("A", {"topic": "t"})
        append_n(eng, 4)
        eng.pump()
        eng.checkpoint()
        before = eng.counter.snapshot()
        self.assertEqual(before["physical_frames"], 4)

        eng2 = SubscriptionEngine(self.dir)  # 重开后计数在快照值上累计
        self.assertEqual(eng2.counter.physical_frames, 4)
        append_n(eng2, 1)
        eng2.pump()
        self.assertEqual(eng2.counter.physical_frames, 5)

    def test_torn_tails_are_truncated_on_reopen(self):
        self.dir = tempfile.mkdtemp(prefix="pd-torn-")
        eng = SubscriptionEngine(self.dir)
        eng.add_subscription("A", {"topic": "t"})
        append_n(eng, 3)
        eng.pump()
        # 向两个日志尾部各塞半个垃圾帧，模拟崩溃撕裂写。
        for path in (eng.log.path, eng.journal.wal_path):
            with open(path, "ab") as f:
                f.write(b"FRM1\x00\x00\x00\xffjunk-partial")
        eng2 = SubscriptionEngine(self.dir)  # 不抛异常即通过
        self.assertEqual(eng2.log.tail_seq, 3)
        append_n(eng2, 1)  # 事件 4 能在截断后的尾部正常追加
        self.assertEqual(eng2.pump()["A"], [4])


if __name__ == "__main__":
    unittest.main(verbosity=2)
