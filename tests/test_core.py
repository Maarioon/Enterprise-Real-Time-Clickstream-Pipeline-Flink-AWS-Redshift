from clicks.detector import detect, shards_needed


def burst(user, ip, start, n):
    return [{"user": user, "ip": ip, "ts": start + (i % 5)} for i in range(n)]


def test_flood_flagged_normal_not():
    ev = burst("bot", "1.1.1.1", 100, 150) + burst("human", "2.2.2.2", 100, 5)
    out = detect(ev)
    assert [(f["user"], f["clicks"], f["window_end"]) for f in out["flagged"]] == [("bot", 150, 105)]


def test_window_edge_belongs_to_one_window():
    ev = [{"user": "u", "ip": "i", "ts": 104}] * 60 + [{"user": "u", "ip": "i", "ts": 105}] * 60
    assert detect(ev)["flagged"] == []                  # 60 + 60 across two windows, neither exceeds 100


def test_late_events_dropped():
    ev = [{"user": "u", "ip": "i", "ts": 1000}] + [{"user": "u", "ip": "i", "ts": 100}] * 200
    out = detect(ev)
    assert out["flagged"] == [] and out["dropped_late"] == 200


def test_shard_sizing():
    assert shards_needed(85_000, 500) == 85
    assert shards_needed(1000, 5000) == 5
