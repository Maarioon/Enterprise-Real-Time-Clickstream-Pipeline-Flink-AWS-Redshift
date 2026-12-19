# Enterprise Real-Time Clickstream Pipeline with Flink & AWS Redshift

Kinesis to Managed Flink to Redshift streaming ingestion, with a five-second click-flood detector that flags suspicious user/IP pairs.

![Architecture](docs/architecture.svg)

## Problem

A media platform needs real-time session tracking and fraud detection inside a 5-second SLA, with results queryable in Redshift.

## Architecture

- Clickstream events enter a Kinesis Data Stream (sized by shard count for throughput). A Managed Service for Apache Flink application runs a tumbling-window SQL query that emits `(user, ip, click_count, window_end)` for any pair over the threshold.
- Redshift streaming ingestion maps the stream into an auto-refreshing materialized view; Grafana monitors throughput.
- `detector.py` implements the same window logic in Python so thresholds and edge cases are testable.

| Component | Role |
|---|---|
| `clicks/detector.py` | 5-second tumbling window click-flood detection |
| `flink/click_fraud.sql` | Flink SQL query |
| `redshift/streaming.sql` | External schema and auto-refresh materialized view |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Window boundaries | Events at a window edge belong to exactly one window; tests lock this |
| Late events | Dropped beyond allowed lateness and counted |
| Shard sizing | `shards_needed` computes shards from expected events/s and record size |

## Getting started

```bash
pip install -r requirements-dev.txt && python -m pytest
```

## How to prove it works

- `pytest` covers thresholds, window edges, lateness and shard sizing.

## Layout

```
src dirs   clicks
other       flink, redshift
tests/      unit tests
```

## License

MIT
