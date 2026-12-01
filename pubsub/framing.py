"""长度前缀 + CRC32 的帧编解码。

帧布局： MAGIC(4) | payload_len(4, 大端) | crc32(4) | payload(json, utf-8)

崩溃模拟时可能在尾部留下半帧。读取方把「文件尾处的不完整帧 / CRC 不匹配」
一律视为撕裂写入（torn tail），返回 None 让上层截断；文件中间的魔数错误
才是真正的损坏，抛 CorruptLog。
"""

import json
import struct
import zlib

MAGIC = b"FRM1"
_HEADER = struct.Struct(">4sII")  # magic, len, crc
HEADER_SIZE = _HEADER.size


class CorruptLog(Exception):
    """文件中间出现无法解释的损坏（区别于尾部撕裂帧）。"""


def encode_frame(record: dict) -> bytes:
    payload = json.dumps(record, ensure_ascii=False, sort_keys=True).encode("utf-8")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER.pack(MAGIC, len(payload), crc) + payload


class FrameReader:
    """逐帧读取；read_frame() 返回 None 表示到达 EOF 或尾部撕裂帧。"""

    def __init__(self, f):
        self.f = f
        self.last_good_end = f.tell()  # 已确认完整帧之后的偏移

    def read_frame(self):
        header = self._read_exact(HEADER_SIZE)
        if header is None:
            return None  # EOF 或半帧头
        magic, length, crc = _HEADER.unpack(header)
        if magic != MAGIC:
            raise CorruptLog(f"坏魔数，偏移 {self.f.tell() - HEADER_SIZE}")
        payload = self._read_exact(length)
        if payload is None:
            return None  # 半帧体：撕裂尾
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            return None  # CRC 不符：撕裂尾（本系统中崩溃只会发生在尾部）
        record = json.loads(payload.decode("utf-8"))
        self.last_good_end = self.f.tell()
        return record

    def _read_exact(self, n):
        data = self.f.read(n)
        if not data or len(data) < n:
            return None
        return data
