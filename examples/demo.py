"""端到端演示：重叠订阅合并、独立回执、取消/重添、合并中途崩溃恢复。

运行：python3 examples/demo.py
"""

import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pubsub import InjectedCrash, SubscriptionEngine  # noqa: E402


def line(t):
    print(f"\n{'─' * 70}\n{t}\n{'─' * 70}")


def main():
    d = tempfile.mkdtemp(prefix="pd-demo-")
    print(f"数据目录（临时）: {d}")

    # 1. 两条规则重叠的持久订阅
    eng = SubscriptionEngine(d)
    eng.add_subscription("orders-A", {"topic": "order", "keys": ["eu"]})
    eng.add_subscription("orders-B", {"topic": "order", "keys": ["eu", "us"]})
    for i in range(1, 7):
        eng.log.append({"topic": "order", "keys": ["eu"], "id": i})
    line("① 独立扫描：各自游标各扫一遍（物理 12 帧）")
    eng.pump()
    print(eng.stats())

    # 2. 合并内部扫描，回执仍独立
    line("② 合并为共享游标；A 全部确认，B 只确认前两条——进度互不影响")
    eng.merge_groups("orders-A", "orders-B")
    for seq in range(1, 7):
        eng.ack("orders-A", seq)
    eng.ack("orders-B", 1)
    eng.ack("orders-B", 2)
    print("A 积压:", eng.get_backlog("orders-A"), "| B 积压:",
          eng.get_backlog("orders-B"))

    # 3. 取消 A，B 不能少收
    line("③ 取消 A；新事件到达后 B 一条不少，且不重复收到旧消息")
    eng.remove_subscription("orders-A")
    for i in range(7, 10):
        eng.log.append({"topic": "order", "keys": ["eu"], "id": i})
    got = eng.pump()
    print("B 本轮新投递:", got["orders-B"],
          "| 完整积压:", eng.get_pending("orders-B"))

    # 4. 重新添加 A，默认不补旧债
    line("④ 同名重新添加 A：默认从日志尾开始，历史旧账不补送")
    eng.add_subscription("orders-A", {"topic": "order", "keys": ["eu"]})
    print("重添后立即 pump（应为空）:", eng.pump())
    eng.log.append({"topic": "order", "keys": ["eu"], "id": 10})
    print("新事件到达后 A 收到:", eng.pump()["orders-A"])

    # 5. 合并操作写一半时退出
    line("⑤ 再建一条订阅，合并事务写到一半模拟崩溃")
    eng.add_subscription("orders-C", {"topic": "order", "keys": ["us"]})
    eng.checkpoint()  # 崩溃前固化一次：状态与读取计数都有持久基线
    before = {s: eng.get_pending(s) for s in eng.subscription_ids()}
    try:
        eng.merge_groups("orders-B", "orders-C", crash_point="mid")
    except InjectedCrash as e:
        print("注入崩溃:", e)

    line("⑥ 重开恢复：未提交事务整体回滚，积压原样保留，可干净重试")
    eng = SubscriptionEngine(d)
    print("B 与 C 仍在不同组:",
          eng.group_of("orders-B"), "!=", eng.group_of("orders-C"))
    for s, backlog in before.items():
        assert eng.get_pending(s) == backlog
        print(f"  {s} 积压恢复一致: {backlog}")
    eng.merge_groups("orders-B", "orders-C")
    print("重试合并成功，组内成员:",
          eng.group_members(eng.group_of("orders-B")))

    line("⑦ 再次重开并统计读取量（计数器随快照恢复）")
    eng = SubscriptionEngine(d)
    print(eng.stats())
    shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
