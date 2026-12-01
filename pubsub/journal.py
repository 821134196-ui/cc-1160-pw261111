"""WAL + 快照持久化。

WAL 里一帧一条记录，事务由 BEGIN / rec* / COMMIT 三种帧界定。
只有读到 COMMIT 的事务才会被 apply；崩溃残留的半帧在打开时按撕裂尾截断，
写了一半没 COMMIT 的事务直接丢弃——这就是「写入一半时退出」的恢复语义。

快照用 tmp + fsync + rename 原子落盘，并记录它所覆盖的 WAL 字节偏移 wal_end；
即使「快照已替换、WAL 还没截断」时崩溃，重开也只会从 wal_end 之后重放，
不会把旧记录 apply 两遍。
"""

import os

from .framing import CorruptLog, FrameReader, encode_frame


class InjectedCrash(Exception):
    """测试用：模拟进程在指定时刻崩溃（已 fsync 的帧仍在盘上）。"""


class Journal:
    def __init__(self, directory: str):
        self.directory = directory
        os.makedirs(directory, exist_ok=True)
        self.snapshot_path = os.path.join(directory, "state.snapshot")
        self.wal_path = os.path.join(directory, "state.wal")
        for p in (self.snapshot_path, self.wal_path):
            if not os.path.exists(p):
                open(p, "ab").close()
        self._txn_seq = 0
        self._in_txn = False

    # ---------------------------------------------------------------- 写事务
    def begin(self):
        assert not self._in_txn
        self._txn_seq += 1
        self._write_frame({"kind": "begin", "txn": self._txn_seq})
        self._in_txn = True
        return self._txn_seq

    def append_record(self, rec: dict):
        assert self._in_txn
        self._write_frame({"kind": "rec", "txn": self._txn_seq, "rec": rec})

    def commit(self, crash_point=None):
        """提交事务。

        crash_point="commit" 时，在写 COMMIT 帧之前模拟崩溃：
        BEGIN 与 rec 帧已 fsync 落盘，但事务永远不会生效。
        """
        assert self._in_txn
        if crash_point == "commit":
            self._in_txn = False
            raise InjectedCrash("崩溃发生在 COMMIT 写入前，事务未生效")
        self._write_frame({"kind": "commit", "txn": self._txn_seq})
        self._in_txn = False

    def _write_frame(self, frame: dict):
        with open(self.wal_path, "ab") as f:
            f.write(encode_frame(frame))
            f.flush()
            os.fsync(f.fileno())

    # ---------------------------------------------------------------- 恢复
    def load(self, initial_state: dict, apply_record, counter=None):
        """返回恢复后的 state；未 COMMIT 的事务与撕裂尾一律丢弃。

        计数器（读取量统计）随快照持久化，重开后在原值上累计。
        """
        state, wal_end, saved_counter = self._load_snapshot(initial_state)
        if counter is not None and saved_counter is not None:
            counter.physical_frames = saved_counter.get("physical_frames", 0)
            counter.observations = saved_counter.get("observations", 0)
            counter.redelivery_reads = saved_counter.get("redelivery_reads", 0)

        with open(self.wal_path, "r+b") as f:
            f.seek(wal_end)
            reader = FrameReader(f)
            buffer = []
            while True:
                frame = reader.read_frame()
                if frame is None:
                    break
                kind = frame.get("kind")
                if kind == "begin":
                    buffer = []
                elif kind == "rec":
                    buffer.append(frame["rec"])
                elif kind == "commit":
                    for rec in buffer:
                        apply_record(state, rec)
                    buffer = []
                else:
                    raise CorruptLog(f"WAL 出现未知帧类型: {kind!r}")
            # 截断撕裂尾；未 COMMIT 的 buffer 自然丢弃。
            f.truncate(reader.last_good_end)
        return state

    def _load_snapshot(self, initial_state):
        if os.path.getsize(self.snapshot_path) == 0:
            return dict(initial_state), 0, None
        with open(self.snapshot_path, "rb") as f:
            reader = FrameReader(f)
            frame = reader.read_frame()
            if frame is None or frame.get("kind") != "snapshot":
                raise CorruptLog("快照帧无法解析")
        return frame["state"], frame["wal_end"], frame.get("counter")

    # ---------------------------------------------------------------- 快照
    def checkpoint(self, state: dict, counter=None):
        """把当前 state 固化为快照，并截断已覆盖的 WAL。

        顺序保证崩溃安全：
        1. 先写一版 wal_end=截断前长度 的快照（覆盖更早快照）；
        2. fsync 截断 WAL；
        3. 再把快照改写为 wal_end=0 并原子替换。
        任一步崩溃：旧快照 + 完整/截断的 WAL 都能重放出同一状态，
        最坏情况只是多重放一遍，不会丢事务也不会重复 apply。
        """
        wal_end = os.path.getsize(self.wal_path)
        counter_d = counter.to_dict() if counter is not None else None

        def write_snapshot(end):
            tmp = self.snapshot_path + ".tmp"
            with open(tmp, "wb") as f:
                f.write(
                    encode_frame(
                        {
                            "kind": "snapshot",
                            "state": state,
                            "wal_end": end,
                            "counter": counter_d,
                        }
                    )
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.snapshot_path)

        write_snapshot(wal_end)
        with open(self.wal_path, "r+b") as f:
            f.truncate(0)
            f.flush()
            os.fsync(f.fileno())
        # WAL 已从偏移 0 重新开始，快照必须同步指向 0。
        write_snapshot(0)
