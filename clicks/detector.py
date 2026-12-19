"""Flag (user, ip) pairs exceeding `threshold` clicks inside a tumbling window."""
from __future__ import annotations

import math
from collections import Counter


def detect(events: list[dict], window_s: int = 5, threshold: int = 100, lateness_s: int = 2) -> dict:
    max_ts = max((e["ts"] for e in events), default=0)
    counts: Counter = Counter()
    dropped = 0
    for e in events:
        if e["ts"] < max_ts - lateness_s - window_s:       # too late to matter: its window is already final
            dropped += 1
            continue
        counts[(e["user"], e["ip"], e["ts"] // window_s * window_s)] += 1
    flagged = [{"user": u, "ip": ip, "window_end": w + window_s, "clicks": c}
               for (u, ip, w), c in sorted(counts.items()) if c > threshold]
    return {"flagged": flagged, "dropped_late": dropped}


def shards_needed(events_per_s: int, avg_record_bytes: int, per_shard_records: int = 1000, per_shard_bytes: int = 1_000_000) -> int:
    return max(math.ceil(events_per_s / per_shard_records), math.ceil(events_per_s * avg_record_bytes / per_shard_bytes))
