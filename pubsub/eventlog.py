"""只追加事件日志。

事件序号 seq 从 1 开始，全局单调；游标用字节偏移 cursor。
写入 fsync 保证持久；打开时把尾部半帧截断到最后一条完整帧。
"""

import os

from .framing import FrameReader, encode_frame


class Event:
    __slots__ = ("seq", "offset", "data")

    def __init__(self, seq, offset, data):
        self.seq = seq
        self.offset = offset
        self.data = data

    def __repr__(self):
        return f"Event(seq={self.seq}, offset={self.offset}, data={self.data!r})"


class EventLog:
    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        # 新建或恢复：截断撕裂尾，并拿到末帧信息。
        self._end_offset, self._tail_seq = self._recover()
        # seq -> offset 内存索引（恢复时全量扫描建立）。
        self._index = {}
        self._build_index()

    # ---------------------------------------------------------------- 恢复
    def _recover(self):
        """扫描全文件，返回 (最后完整帧之后的偏移, 末帧 seq)，并截断撕裂尾。"""
        if not os.path.exists(self.path):
            open(self.path, "ab").close()
            return 0, 0
        tail_seq = 0
        with open(self.path, "r+b") as f:
            reader = FrameReader(f)
            while True:
                rec = reader.read_frame()
                if rec is None:
                    break
                tail_seq = rec["seq"]
            good_end = reader.last_good_end
            f.truncate(good_end)
        return good_end, tail_seq

    def _build_index(self):
        with open(self.path, "rb") as f:
            reader = FrameReader(f)
            while True:
                rec = reader.read_frame()
                if rec is None:
                    break
                self._index[rec["seq"]] = rec["offset"]

    # ---------------------------------------------------------------- 写入
    def append(self, data, *, fsync=True) -> Event:
        self._tail_seq += 1
        rec = {"seq": self._tail_seq, "offset": self._end_offset, "data": data}
        frame = encode_frame(rec)
        with open(self.path, "ab") as f:
            f.write(frame)
            if fsync:
                f.flush()
                os.fsync(f.fileno())
        self._index[rec["seq"]] = rec["offset"]
        self._end_offset += len(frame)
        return Event(rec["seq"], rec["offset"], data)

    # ---------------------------------------------------------------- 读取
    def scan(self, start_offset: int, counter=None, max_events=None):
        """从 start_offset 起顺序产出 Event，直到日志尾。

        physical_frames 按实际解析的帧计数；调用方负责按组/订阅计 observations。
        """
        n = 0
        with open(self.path, "rb") as f:
            f.seek(start_offset)
            reader = FrameReader(f)
            while True:
                rec = reader.read_frame()
                if rec is None:
                    break
                if counter is not None:
                    counter.physical_frames += 1
                n += 1
                yield Event(rec["seq"], rec["offset"], rec["data"])
                if max_events is not None and n >= max_events:
                    return

    def read_at(self, seq: int, counter=None):
        """按 seq 随机读一帧（重放在途消息用），读不到返回 None。"""
        offset = self._index.get(seq)
        if offset is None:
            return None
        with open(self.path, "rb") as f:
            f.seek(offset)
            reader = FrameReader(f)
            rec = reader.read_frame()
        if rec is None:
            return None
        if counter is not None:
            counter.redelivery_reads += 1
        return Event(rec["seq"], rec["offset"], rec["data"])

    # ---------------------------------------------------------------- 信息
    @property
    def tail_seq(self) -> int:
        return self._tail_seq

    @property
    def end_offset(self) -> int:
        return self._end_offset

    def offset_of(self, seq: int):
        return self._index.get(seq)
