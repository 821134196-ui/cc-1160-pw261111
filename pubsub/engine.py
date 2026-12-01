"""订阅引擎：持久规则 + 共享读游标 + 每订阅独立回执。

不变量
------
1. 一个组（group）持有一个共享读游标 cursor；组内一次物理扫描把事件扇出给
   所有成员订阅，重叠区域物理上只读一遍。
2. 每条订阅各自维护回执状态（hwm 连续确认高水位 / acked 乱序确认集合 /
   pending 在途集合），确认进度互不影响。
3. scan_advance（推进游标）与该轮全部 deliver 记录写在同一个 WAL 事务里：
   要么一起生效，要么崩溃后一起回滚，游标不会越过未投递的消息。
4. 新订阅默认从日志尾（now）开始，重新添加不会补送旧消息。
5. 合并游标取各方「最早未确认消息位置」的最小值：落后的订阅追赶时，
   已确认的部分连物理重读都不需要；未确认部分物理重读，但靠 hwm/acked
   在扇出时去重，逻辑上不重复投递。
"""

import os

from .eventlog import EventLog
from .framing import CorruptLog
from .journal import InjectedCrash, Journal
from .metrics import ReadCounter


def _sorted_contains(seq_list, seq):
    import bisect

    i = bisect.bisect_left(seq_list, seq)
    return i < len(seq_list) and seq_list[i] == seq


def _sorted_add(seq_list, seq):
    import bisect

    bisect.insort(seq_list, seq)


def _sorted_discard(seq_list, seq):
    import bisect

    i = bisect.bisect_left(seq_list, seq)
    if i < len(seq_list) and seq_list[i] == seq:
        seq_list.pop(i)


class SubscriptionEngine:
    # ------------------------------------------------------------ 打开/恢复
    def __init__(self, directory: str):
        self.directory = directory
        os.makedirs(directory, exist_ok=True)
        self.log = EventLog(os.path.join(directory, "events.log"))
        self.journal = Journal(os.path.join(directory, "wal"))
        self.counter = ReadCounter()
        self.state = self.journal.load(
            self._initial_state(), self._apply, counter=self.counter
        )

    @staticmethod
    def _initial_state():
        return {"subs": {}, "groups": {}}

    # ------------------------------------------------------------ 规则管理
    def add_subscription(self, sub_id: str, filter_, *, position="now"):
        """添加持久订阅规则。

        position：
          - "now"（默认）：从当前日志尾开始，历史消息一律不补送；
          - {"start_seq": n}：从事件 n 开始（仅显式要求时使用）。
        """
        if sub_id in self.state["subs"]:
            raise ValueError(f"订阅已存在: {sub_id}")
        if position == "now":
            start_seq = self.log.tail_seq + 1
            cursor = self.log.end_offset
        elif isinstance(position, dict) and "start_seq" in position:
            start_seq = position["start_seq"]
            cursor = self.log.offset_of(start_seq) or 0
        else:
            raise ValueError(f"非法 position: {position!r}")

        group_id = f"g-{sub_id}"
        rec = {
            "op": "sub_add",
            "sub_id": sub_id,
            "filter": dict(filter_),
            "group_id": group_id,
            "start_seq": start_seq,
            "cursor": cursor,
        }
        self._commit([rec])
        return {"sub_id": sub_id, "group_id": group_id, "start_seq": start_seq}

    def remove_subscription(self, sub_id: str):
        """取消订阅：只删自己的规则与回执，组内其他订阅的进度纹丝不动。"""
        if sub_id not in self.state["subs"]:
            raise ValueError(f"订阅不存在: {sub_id}")
        group_id = self.state["subs"][sub_id]["group"]
        recs = [{"op": "sub_remove", "sub_id": sub_id}]
        remaining = [
            s for s, m in self.state["subs"].items()
            if s != sub_id and m["group"] == group_id
        ]
        if not remaining:
            recs.append({"op": "group_remove", "group_id": group_id})
        self._commit(recs)

    def merge_groups(self, sub_a: str, sub_b: str, *, crash_point=None):
        """把两条重叠订阅合并到同一共享游标。

        合并是多记录事务（attach 逐条迁移 + group_remove）。
        crash_point="mid"：attach 写到一半时崩溃，重开后合并完全回滚，
        两条订阅仍各自独立、且各自积压不丢。
        """
        subs, groups = self.state["subs"], self.state["groups"]
        if sub_a not in subs or sub_b not in subs:
            raise ValueError("待合并的订阅不存在")
        ga, gb = subs[sub_a]["group"], subs[sub_b]["group"]
        if ga == gb:
            return ga
        if not self._filters_overlap(subs[sub_a]["filter"], subs[sub_b]["filter"]):
            raise ValueError("过滤器不重叠，不允许合并")

        members = sorted(s for s, m in subs.items() if m["group"] == gb)
        # 合并后的共享游标 = 各成员「最早未确认消息位置」的最小值。
        # 已确认部分靠 hwm/acked 在扇出时去重：物理重读，逻辑不重投。
        merged_cursor = self._group_catchup_cursor(ga, gb)
        recs = [{"op": "merge_begin", "group_id": ga, "cursor": merged_cursor}]
        for s in members:
            recs.append({"op": "merge_attach", "sub_id": s, "group_id": ga})
        recs.append({"op": "group_remove", "group_id": gb})
        self._commit(recs, crash_point=crash_point, mid_index=(1 + len(members) // 2))
        return ga

    # ------------------------------------------------------------ 扫描/投递
    def pump(self, *, max_groups=None, crash_point=None):
        """对每个组做一轮共享扫描并投递，返回 {sub_id: [seq,...]} 本轮投递。"""
        delivered_now = {}
        for gi, group_id in enumerate(sorted(self.state["groups"])):
            if max_groups is not None and gi >= max_groups:
                break
            got = self._pump_group(group_id, crash_point=crash_point)
            for sub_id, seqs in got.items():
                delivered_now.setdefault(sub_id, []).extend(seqs)
        return delivered_now

    def _pump_group(self, group_id, *, crash_point=None):
        group = self.state["groups"][group_id]
        members = [
            s for s, m in self.state["subs"].items() if m["group"] == group_id
        ]
        if not members:
            return {}

        # 一次物理扫描（共享游标），事件在内存中扇出给各订阅。
        events = list(self.log.scan(group["cursor"], counter=self.counter))
        if not events:
            return {}
        self.counter.observations += len(events) * len(members)

        recs = []
        per_sub = {}
        for ev in events:
            for sub_id in members:
                m = self.state["subs"][sub_id]
                if self._eligible(m, ev):
                    recs.append(
                        {"op": "deliver", "sub_id": sub_id, "seq": ev.seq}
                    )
                    per_sub.setdefault(sub_id, []).append(ev.seq)
        # 游标推进与投递同事务：崩溃则整轮回滚，重开后从旧游标重扫。
        recs.append(
            {
                "op": "scan_advance",
                "group_id": group_id,
                "cursor": events[-1].offset + self._frame_size_after(events[-1]),
            }
        )
        self._commit(recs, crash_point=crash_point)
        return per_sub

    def _frame_size_after(self, ev):
        """events.log 中 ev 这一帧占用的字节数（用于把游标推到帧之后）。"""
        nxt = self.log.offset_of(ev.seq + 1)
        if nxt is not None:
            return nxt - ev.offset
        return self.log.end_offset - ev.offset

    # ------------------------------------------------------------ 回执
    def ack(self, sub_id: str, seq: int):
        """单条确认；幂等。只影响该订阅自己的回执。"""
        if sub_id not in self.state["subs"]:
            raise ValueError(f"订阅不存在: {sub_id}")
        m = self.state["subs"][sub_id]
        if seq <= m["hwm"] or _sorted_contains(m["acked"], seq):
            return  # 幂等
        if not _sorted_contains(m["pending"], seq):
            # 没在途也没确认过：超出投递范围的确认直接忽略，保持幂等语义。
            if seq <= self.log.tail_seq:
                return
            raise ValueError(f"seq {seq} 尚未投递给 {sub_id}")
        self._commit([{"op": "ack", "sub_id": sub_id, "seq": seq}])

    def redeliver_pending(self, sub_id: str):
        """把该订阅所有在途未确认消息重新读一遍并返回（崩溃恢复的核心动作）。

        每帧随机读一次，计入 redelivery_reads——恢复范围由 pending 大小决定。
        """
        if sub_id not in self.state["subs"]:
            raise ValueError(f"订阅不存在: {sub_id}")
        m = self.state["subs"][sub_id]
        out = []
        for seq in list(m["pending"]):
            ev = self.log.read_at(seq, counter=self.counter)
            if ev is not None:
                out.append(ev)
        return out

    def get_pending(self, sub_id: str):
        return list(self.state["subs"][sub_id]["pending"])

    def get_backlog(self, sub_id: str):
        """未确认消息数（在途 + 尚未扫描到的匹配消息无法精确预知，这里指在途）。"""
        return len(self.state["subs"][sub_id]["pending"])

    def checkpoint(self):
        """把当前状态固化快照并截断 WAL。"""
        self.journal.checkpoint(self.state, counter=self.counter)

    # ------------------------------------------------------------ 视图/统计
    def subscription_ids(self):
        return sorted(self.state["subs"])

    def group_of(self, sub_id):
        return self.state["subs"][sub_id]["group"]

    def group_members(self, group_id):
        return sorted(
            s for s, m in self.state["subs"].items() if m["group"] == group_id
        )

    def hwm(self, sub_id):
        return self.state["subs"][sub_id]["hwm"]

    def stats(self):
        return {
            "subscriptions": len(self.state["subs"]),
            "groups": len(self.state["groups"]),
            "reads": self.counter.snapshot(),
            "backlog": {
                s: len(m["pending"]) for s, m in self.state["subs"].items()
            },
            "cursors": {g: grp["cursor"] for g, grp in self.state["groups"].items()},
        }

    # ============================================================ 内部实现
    def _commit(self, recs, *, crash_point=None, mid_index=None):
        txn = self.journal.begin()
        try:
            if crash_point == "mid":
                if mid_index is None:
                    mid_index = max(1, len(recs) // 2)
                for i, rec in enumerate(recs):
                    if i == mid_index:
                        raise InjectedCrash("崩溃发生在多记录事务写入中途")
                    self.journal.append_record(rec)
            else:
                for rec in recs:
                    self.journal.append_record(rec)
            self.journal.commit(crash_point=crash_point)
        except InjectedCrash:
            # 进程已“崩溃”：本实例状态作废，重开由 Journal.load 回滚未提交事务。
            raise
        for rec in recs:
            self._apply(self.state, rec)

    def _eligible(self, m, ev):
        if ev.seq < m["start_seq"]:
            return False
        if ev.seq <= m["hwm"] or _sorted_contains(m["acked"], ev.seq):
            return False  # 合并追赶时的物理重读：逻辑上不重复投递
        if _sorted_contains(m["pending"], ev.seq):
            return False
        return self._match(m["filter"], ev.data)

    @staticmethod
    def _match(filter_, data):
        if "topic" in filter_ and data.get("topic") != filter_["topic"]:
            return False
        if "keys" in filter_:
            wanted = set(filter_["keys"])
            if wanted and not wanted & set(data.get("keys", ())):
                return False
        return True

    @staticmethod
    def _filters_overlap(f1, f2):
        if f1.get("topic") != f2.get("topic"):
            return False
        k1, k2 = set(f1.get("keys", ())), set(f2.get("keys", ()))
        if not k1 or not k2:
            return True  # 一边是全集，必然重叠
        return bool(k1 & k2)

    def _group_catchup_cursor(self, *group_ids):
        """合并游标：取所有成员「最早未确认消息」的最小偏移。

        组游标会在扫描时无条件推进到日志尾（即使事件被过滤器跳过），
        因此真正代表「这个组还有多少旧账」的是成员的 pending 起点，
        而不是组游标本身。全员无积压时退化为日志尾（无需回退）。
        """
        earliest = None
        for gid in group_ids:
            for s, m in self.state["subs"].items():
                if m["group"] != gid or not m["pending"]:
                    continue
                first_pending = m["pending"][0]
                if earliest is None or first_pending < earliest:
                    earliest = first_pending
        if earliest is None:
            return self.log.end_offset
        return self.log.offset_of(earliest)

    # ------------------------------------------------------------ WAL 回放
    def _apply(self, state, rec):
        op = rec["op"]
        subs, groups = state["subs"], state["groups"]

        if op == "sub_add":
            groups[rec["group_id"]] = {"cursor": rec["cursor"]}
            subs[rec["sub_id"]] = {
                "filter": rec["filter"],
                "group": rec["group_id"],
                "start_seq": rec["start_seq"],
                "hwm": 0,
                "acked": [],
                "pending": [],
            }
        elif op == "sub_remove":
            del subs[rec["sub_id"]]
        elif op == "group_remove":
            groups.pop(rec["group_id"], None)
        elif op == "merge_begin":
            groups[rec["group_id"]]["cursor"] = rec["cursor"]
        elif op == "merge_attach":
            subs[rec["sub_id"]]["group"] = rec["group_id"]
        elif op == "scan_advance":
            groups[rec["group_id"]]["cursor"] = rec["cursor"]
        elif op == "deliver":
            m = subs[rec["sub_id"]]
            _sorted_add(m["pending"], rec["seq"])
        elif op == "ack":
            m = subs[rec["sub_id"]]
            seq = rec["seq"]
            _sorted_discard(m["pending"], seq)
            if seq > m["hwm"]:
                _sorted_add(m["acked"], seq)
                # 推进连续高水位，顺带压缩 acked 集合。
                hwm = m["hwm"]
                while True:
                    nxt = hwm + 1
                    if _sorted_contains(m["acked"], nxt):
                        _sorted_discard(m["acked"], nxt)
                        hwm = nxt
                    else:
                        break
                m["hwm"] = hwm
        else:
            raise CorruptLog(f"未知操作记录: {op!r}")
