from __future__ import annotations

import zlib

def calculate_partition(value: str, partition_count: int) -> int:
    """
    ``partition = zlib.crc32(job_id.encode("utf-8")) % partition_count`` (IEEE CRC32).
    """
    if partition_count < 1:
        raise ValueError("partition_count must be >= 1")
    normalized = str(value or "").strip()
    crc = zlib.crc32(normalized.encode("utf-8")) & 0xFFFFFFFF
    return int(crc % partition_count)