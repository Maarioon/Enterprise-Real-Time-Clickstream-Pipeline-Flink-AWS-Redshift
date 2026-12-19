# Enterprise Real-Time Clickstream Pipeline with Flink & AWS Redshift

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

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

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/Enterprise-Real-Time-Clickstream-Pipeline-Flink-AWS-Redshift.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers thresholds, window edges, lateness and shard sizing.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `clicks/detector.py` | Flag (user, ip) pairs exceeding `threshold` clicks inside a tumbling window. |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docs/architecture.md` | Documentation |
| `flink/click_fraud.sql` | SQL script |
| `redshift/streaming.sql` | SQL: clickstream_mv |
| `requirements-dev.txt` | Python dependencies |
| `tests/test_core.py` | Unit tests (4 test functions) |

## License

MIT
