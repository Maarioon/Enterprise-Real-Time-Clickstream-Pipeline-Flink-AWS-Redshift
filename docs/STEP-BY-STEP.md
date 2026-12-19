# Enterprise Real-Time Clickstream Pipeline with Flink & AWS Redshift: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Verify it works](#verify-it-works)
8. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
9. [Make it your own](#make-it-your-own)
10. [Troubleshooting](#troubleshooting)
11. [Clean up](#clean-up)
12. [Further reading](#further-reading)

## What you are building

Kinesis to Managed Flink to Redshift streaming ingestion, with a five-second click-flood detector that flags suspicious user/IP pairs.

**The problem it solves.** A media platform needs real-time session tracking and fraud detection inside a 5-second SLA, with results queryable in Redshift.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Beginner-friendly |
| Time to reproduce | 1 to 2 hours |
| What you need | Git, Python 3.11+ |
| Cloud cost | Nothing. Everything runs locally. |

**How much has been verified.** The unit tests pass (4 tests on the last run). Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

## Get the code

```bash
git clone https://github.com/Maarioon/Enterprise-Real-Time-Clickstream-Pipeline-Flink-AWS-Redshift.git
cd Enterprise-Real-Time-Clickstream-Pipeline-Flink-AWS-Redshift
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `clicks/__init__.py` | Package marker |
| `clicks/detector.py` | Flag (user, ip) pairs exceeding `threshold` clicks inside a tumbling window. |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `flink/click_fraud.sql` | SQL script |
| `redshift/streaming.sql` | SQL: clickstream_mv |
| `requirements-dev.txt` | Python dependencies |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (4 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
4 passed, 1 warning in 0.04s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. Clickstream events enter a Kinesis Data Stream (sized by shard count for throughput).

**What and why.** Clickstream events enter a Kinesis Data Stream (sized by shard count for throughput). A Managed Service for Apache Flink application runs a tumbling-window SQL query that emits `(user, ip, click_count, window_end)` for any pair over the threshold.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 2. Redshift streaming ingestion maps the stream into an auto-refreshing materialized...

**What and why.** Redshift streaming ingestion maps the stream into an auto-refreshing materialized view; Grafana monitors throughput.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 3. detector.py implements the same window logic in Python so thresholds and edge cases...

**What and why.** `detector.py` implements the same window logic in Python so thresholds and edge cases are testable.

**Files for this step:** `clicks/detector.py`

`clicks/detector.py` explained: Flag (user, ip) pairs exceeding `threshold` clicks inside a tumbling window.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `detect` | def | `(events: list[dict], window_s: int=5, threshold: int=100, lateness_s: int=2) -> dict` | see source |
| `shards_needed` | def | `(events_per_s: int, avg_record_bytes: int, per_shard_records: int=1000, per_shard_bytes: int=1000000) -> int` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `detect` (line 8)
  - **Takes** `events` (`list[dict]`), `window_s` (`int`), `threshold` (`int`), `lateness_s` (`int`)
  - **Decides on** `e['ts'] < max_ts - lateness_s - window_s`
  - **Calls** `Counter`
  - **Returns** `{'flagged': flagged, 'dropped_late': dropped}`
- `shards_needed` (line 22)
  - **Takes** `events_per_s` (`int`), `avg_record_bytes` (`int`), `per_shard_records` (`int`), `per_shard_bytes` (`int`)
  - **Calls** `ceil`
  - **Returns** `max(math.ceil(events_per_s / per_shard_records), math.ceil(events_per_`

<details>
<summary><code>clicks/detector.py</code> (23 lines) &mdash; click to read the full file</summary>

```python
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
```

</details>

**Checkpoint 3.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `flink/click_fraud.sql`, `redshift/streaming.sql`

<details>
<summary><code>flink/click_fraud.sql</code> (8 lines) &mdash; click to read the full file</summary>

```sql
SELECT
  user_id,
  ip_address,
  COUNT(click_id) AS click_count,
  TUMBLE_END(event_time, INTERVAL '5' SECOND) AS window_end
FROM clickstream_kinesis
GROUP BY user_id, ip_address, TUMBLE(event_time, INTERVAL '5' SECOND)
HAVING COUNT(click_id) > 100;
```

</details>

<details>
<summary><code>redshift/streaming.sql</code> (6 lines) &mdash; click to read the full file</summary>

```sql
CREATE EXTERNAL SCHEMA kds FROM KINESIS IAM_ROLE 'arn:aws:iam::<account>:role/redshift-streaming';

CREATE MATERIALIZED VIEW clickstream_mv AUTO REFRESH YES AS
SELECT approximate_arrival_timestamp,
       JSON_PARSE(kinesis_data) AS payload
FROM kds."clickstream-input-stream";
```

</details>

**Checkpoint 4.** Re-read the files above and confirm you can explain what each one does before moving on. If a test fails, the failure message names the exact function and the expected value.

### SQL

`flink/click_fraud.sql` (SQL script). Run it against your database with `psql -f flink/click_fraud.sql` (PostgreSQL) or paste it into your SQL client.

`redshift/streaming.sql` (SQL: clickstream_mv). Run it against your database with `psql -f redshift/streaming.sql` (PostgreSQL) or paste it into your SQL client.

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_flood_flagged_normal_not` | Flood flagged normal not. |
| `tests/test_core.py` | `test_window_edge_belongs_to_one_window` | Window edge belongs to one window. |
| `tests/test_core.py` | `test_late_events_dropped` | Late events dropped. |
| `tests/test_core.py` | `test_shard_sizing` | Shard sizing. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers thresholds, window edges, lateness and shard sizing.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (18 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Swap the inputs.** Replace sample data and config values with your own sources, keeping the data shapes the tests expect.
4. **Change one behaviour at a time.** Write or edit a test first, watch it fail, change the code until it passes.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Window boundaries | Events at a window edge belong to exactly one window; tests lock this |
| Late events | Dropped beyond allowed lateness and counted |
| Shard sizing | `shards_needed` computes shards from expected events/s and record size |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |

## Clean up

Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Apache Flink documentation](https://nightlies.apache.org/flink/flink-docs-stable/)
- [pytest documentation](https://docs.pytest.org/)
- [AWS documentation](https://docs.aws.amazon.com/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

