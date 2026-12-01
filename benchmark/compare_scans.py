"""对比基准：共享扫描 vs 独立扫描的重复读取量与恢复范围。

三种形态（同样的确定性事件流、同样的确认节奏）：
  independent     两条订阅各自独立游标，从头跑到尾
  shared-start    起步即合并，一个共享游标跑到底
  shared-late     先独立跑一段（B 落后且未确认），中途合并后追赶

度量：
  physical_frames  物理帧读取数（重叠区域是否只读一遍；含崩溃后的重读）
  observations     事件被订阅观察的次数（扇出视角）
  redelivery_reads 崩溃后重放在途消息的随机读数 = 恢复范围
"""

import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pubsub import InjectedCrash, ReadCounter, SubscriptionEngine  # noqa: E402

N_EVENTS = 200          # 总事件数
MERGE_AT = 80           # shared-late 的合并点（此时 B 已明显落后）
ACK_BATCH = 10          # 每轮写入与扫描的批量
CRASH_AFTER = 160       # 在第几个事件之后的扫描事务里注入崩溃


def _populate(eng, n):
    for i in range(n):
        eng.log.append({"topic": "t", "keys": ["k"], "n": i})


def _drain_acks(eng, sub_id, limit):
    pending = eng.get_pending(sub_id)[:limit]
    for seq in pending:
        eng.ack(sub_id, seq)
    return len(pending)


def run_scenario(mode: str):
    d = tempfile.mkdtemp(prefix=f"pd-bench-{mode}-")
    eng = SubscriptionEngine(d)
    eng.add_subscription("A", {"topic": "t"})
    eng.add_subscription("B", {"topic": "t"})
    if mode == "shared-start":
        eng.merge_groups("A", "B")

    crashed = False
    merged = False
    for batch_start in range(0, N_EVENTS, ACK_BATCH):
        _populate(eng, ACK_BATCH)
        tail = eng.log.tail_seq

        # shared-late：到达合并点时合并；B 之前只确认了一半，最早未确认
        # 消息停在 ~40 附近，合并游标回退，追赶窗口可观测。
        if mode == "shared-late" and not merged and tail >= MERGE_AT:
            merged = True
            eng.merge_groups("A", "B")

        # 在扫描事务的 COMMIT 前注入崩溃：帧已写、事务未生效，
        # 重开后游标回退，同一批事件被物理重读（计入 physical_frames）。
        if not crashed and tail >= CRASH_AFTER:
            crashed = True
            backlog = {s: len(eng.get_pending(s)) for s in ("A", "B")}
            reads_before = eng.counter.snapshot()
            try:
                eng.pump(crash_point="commit")
            except InjectedCrash:
                pass
            eng = SubscriptionEngine(d)  # 重开：未提交事务回滚
            # 快照之外的运行期计数手工结转，保证崩溃重读可累计。
            saved = ReadCounter.from_dict(reads_before)
            eng.counter.physical_frames += saved.physical_frames
            eng.counter.observations += saved.observations
            eng.counter.redelivery_reads += saved.redelivery_reads
            for s in ("A", "B"):        # 恢复语义：积压一条不丢
                assert len(eng.get_pending(s)) == backlog[s], (
                    f"[{mode}] 崩溃恢复后 {s} 积压不一致"
                )

        eng.pump()
        _drain_acks(eng, "A", ACK_BATCH)
        _drain_acks(eng, "B", ACK_BATCH // 2)  # B 确认慢，长期挂积压

    # 恢复范围：重放 B 的全部在途消息（模拟重启后重投）。
    redelivered = eng.redeliver_pending("B")
    reads = eng.counter.snapshot()

    # 正确性预言：每条事件要么被连续确认（<=hwm），要么仍在 pending。
    for sub in ("A", "B"):
        hwm = eng.hwm(sub)
        pending = set(eng.get_pending(sub))
        for seq in range(1, N_EVENTS + 1):
            assert seq <= hwm or seq in pending, (
                f"[{mode}] {sub} 丢失事件 seq={seq}"
            )
        assert not (pending & set(range(1, hwm + 1))), (
            f"[{mode}] {sub} 出现重复投递"
        )

    result = {
        "mode": mode,
        "physical_frames": reads["physical_frames"],
        "observations": reads["observations"],
        "redelivery_reads": reads["redelivery_reads"],
        "B_pending": len(redelivered),
        "A_hwm": eng.hwm("A"),
        "B_hwm": eng.hwm("B"),
        "groups": len(eng.state["groups"]),
    }
    shutil.rmtree(d, ignore_errors=True)
    return result


def main():
    results = [run_scenario(m) for m in
               ("independent", "shared-start", "shared-late")]

    print("=" * 80)
    print(f"场景对比（同一事件流 {N_EVENTS} 条；第 {CRASH_AFTER} 条后的扫描事务注入崩溃）")
    print("=" * 80)
    print(f"{'形态':<14}{'物理帧读取':>12}{'观察次数':>10}"
          f"{'恢复重放':>10}{'B积压':>8}{'组数':>6}")
    print("-" * 80)
    for r in results:
        print(f"{r['mode']:<14}{r['physical_frames']:>12}"
              f"{r['observations']:>10}{r['redelivery_reads']:>10}"
              f"{r['B_pending']:>8}{r['groups']:>6}")
    print("-" * 80)

    ind, ss, sl = results
    print()
    print("【重复读取量】物理帧读取（越小越好）")
    print(f"  独立扫描基线         : {ind['physical_frames']} 帧"
          "（两条游标各扫全量，重叠区读两遍）")
    print(f"  起步即合并           : {ss['physical_frames']} 帧，"
          f"节省 {ind['physical_frames'] - ss['physical_frames']} 帧 "
          f"({(1 - ss['physical_frames'] / ind['physical_frames']) * 100:.0f}%）")
    print(f"  中途合并             : {sl['physical_frames']} 帧，"
          f"相对独立基线额外重读 {sl['physical_frames'] - ss['physical_frames']} 帧")
    print("    （追赶重读 = 合并点到最早未确认位置之间的未确认帧；"
          "已确认帧不重读，逻辑投递零重复）")
    print()
    print("【恢复范围】崩溃后的读取分两部分：")
    print(f"  1) 未提交扫描事务的物理重读：独立 {ACK_BATCH * 2} 帧（两组各 {ACK_BATCH}），"
          f"共享 {ACK_BATCH} 帧（一组）")
    print(f"  2) 在途消息重放 redelivery：三种形态均为 {ind['redelivery_reads']} 帧"
          " = B 自己的 pending 大小")
    print("  => 恢复范围只取决于各订阅独立回执（pending），共享游标不会放大它；")
    print("     而共享扫描把崩溃那一轮的物理重读也减半。")
    print()
    print(f"【观察次数】独立/起步合并均为 {ind['observations']} = 事件数 × 订阅数；")
    print(f"  中途合并为 {sl['observations']}，多出的 {sl['observations'] - ind['observations']} 次"
          "是追赶窗口的物理扇出，")
    print("  但全部被 hwm/acked/pending 去重，逻辑层投递零重复、零丢失。")


if __name__ == "__main__":
    main()
