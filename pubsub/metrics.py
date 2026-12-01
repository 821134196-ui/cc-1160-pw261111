"""读取量统计：区分物理帧读取与「同一事件被读了几次」。

- physical_frames：从事件日志里实际解析过的帧数（共享扫描时，重叠区域物理上只读一遍）。
- observations：事件被读到的次数（每个事件按订阅/组维度计数，用于度量重复读取量）。
- redelivery_reads：重放（崩溃后重新投递在途消息 / 显式重投）读到的帧数，
  这部分决定「恢复范围」。
"""


class ReadCounter:
    def __init__(self):
        self.physical_frames = 0
        self.observations = 0
        self.redelivery_reads = 0

    def snapshot(self) -> dict:
        return {
            "physical_frames": self.physical_frames,
            "observations": self.observations,
            "redelivery_reads": self.redelivery_reads,
        }

    def to_dict(self):
        return self.snapshot()

    @classmethod
    def from_dict(cls, d):
        c = cls()
        if d:
            c.physical_frames = d.get("physical_frames", 0)
            c.observations = d.get("observations", 0)
            c.redelivery_reads = d.get("redelivery_reads", 0)
        return c

    def __repr__(self):
        return (
            f"ReadCounter(physical={self.physical_frames}, "
            f"observations={self.observations}, "
            f"redelivery={self.redelivery_reads})"
        )
