# Hands-on walkthrough: detect click fraud in 5-second windows, and stream the same data into Redshift

Two real-time questions on one clickstream: **"is some user or IP clicking suspiciously fast right now?"** (answered continuously by **Apache Flink** over Kinesis) and **"what happened, in SQL, as soon as it happened?"** (answered by **Amazon Redshift streaming ingestion** from the same Kinesis stream). This project gives you the fraud logic as tested Python (`clicks/detector.py`), the equivalent Flink SQL (`flink/click_fraud.sql`), the Redshift streaming SQL (`redshift/streaming.sql`) and a shard-sizing calculator.

Time: about 75 minutes. Python 3.11+ for the logic. Managed Service for Apache Flink and Redshift need an AWS lab account; the SQL files are provided to run there.

---

## The flow

```
website -> Kinesis data stream "clickstream-input-stream"
   |-> Flink (tumbling 5 s windows, count per user and IP, flag > 100) -> alerts
   |-> Redshift streaming ingestion -> materialized view clickstream_mv (JSON payload) -> BI queries
```

---

## Step 1. Tests

```powershell
git clone https://github.com/Maarioon/Enterprise-Real-Time-Clickstream-Pipeline-Flink-AWS-Redshift.git
cd Enterprise-Real-Time-Clickstream-Pipeline-Flink-AWS-Redshift
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. The fraud rule (`clicks/detector.py`)

`detect(events, window_s=5, threshold=100, lateness_s=2)` counts clicks per `(user, ip, window)` where a **tumbling window** is a fixed 5 second slice (`ts // 5 * 5`), and flags any pair with **more than 100** clicks in one window. It also drops events that are **too late** (older than the newest event minus lateness minus one window) and reports how many it dropped. Real runs:

```text
a bot with 150 clicks in 5 s (ts 100..104) and a human with 5
  -> flagged: [{'user': 'bot', 'ip': '1.1.1.1', 'window_end': 105, 'clicks': 150}], dropped_late: 0

60 clicks at ts 104 and 60 at ts 105 (120 clicks, but split across a window boundary)
  -> flagged: []          each window holds 60, below 100

one event at ts 1000 and 200 events at ts 100
  -> flagged: [], dropped_late: 200      the 200 are far older than the watermark: ignored
```

The second case is the honest weakness of tumbling windows: a burst that straddles a boundary can hide. **Sliding** (hopping) windows or a per-user rate counter close that gap (exercise 2). The third case shows why lateness is configurable: the older events would otherwise reopen windows long since reported.

## Step 3. The same logic in Flink SQL (`flink/click_fraud.sql`)

```sql
SELECT user_id, ip_address, COUNT(click_id) AS click_count,
       TUMBLE_END(event_time, INTERVAL '5' SECOND) AS window_end
FROM clickstream_kinesis
GROUP BY user_id, ip_address, TUMBLE(event_time, INTERVAL '5' SECOND)
HAVING COUNT(click_id) > 100;
```

`clickstream_kinesis` is a Flink table you declare over the Kinesis stream, with a **watermark** on `event_time` (for example `WATERMARK FOR event_time AS event_time - INTERVAL '2' SECOND`, the SQL form of `lateness_s`). Run it in **Managed Service for Apache Flink** (Studio notebook for development) and send the results to an output stream or an SNS-triggering Lambda. Compare its output on sample data with `detect` to validate both.

## Step 4. Size the stream (`shards_needed`)

A Kinesis provisioned shard accepts about **1,000 records per second and 1 MB per second**. `shards_needed(events_per_s, avg_record_bytes)` returns the larger of the two requirements:

```text
shards_needed(85_000, 500)   -> 85     85,000 rec/s hits the record limit (85 x 1,000)
shards_needed(1_000, 5_000)  -> 5      5 MB/s of data needs 5 shards although records alone need 1
shards_needed(500, 100)      -> 1
```

Add headroom (30 to 50 %) for bursts and uneven partition keys, or use **on-demand** mode and let Kinesis scale. Choose a partition key (such as `user_id`) that spreads load evenly; one hot key can saturate a single shard however many you add.

## Step 5. Stream into Redshift (`redshift/streaming.sql`)

```sql
CREATE EXTERNAL SCHEMA kds FROM KINESIS IAM_ROLE 'arn:aws:iam::<account>:role/redshift-streaming';

CREATE MATERIALIZED VIEW clickstream_mv AUTO REFRESH YES AS
SELECT approximate_arrival_timestamp, JSON_PARSE(kinesis_data) AS payload
FROM kds."clickstream-input-stream";
```

Replace `<account>` with your account ID (the file uses a placeholder). The IAM role must allow Redshift to read the stream (`kinesis:DescribeStreamSummary`, `GetShardIterator`, `GetRecords`, `ListShards`) and be associated with your Redshift cluster or serverless namespace. After that, query the JSON with PartiQL:

```sql
SELECT payload.user_id::varchar AS user_id, count(*) AS clicks
FROM clickstream_mv
WHERE approximate_arrival_timestamp > getdate() - interval '10 minutes'
GROUP BY 1 ORDER BY 2 DESC LIMIT 10;
```

Streaming ingestion with auto refresh gives seconds-level freshness without a Firehose and a COPY job.

## Step 6. Try it end to end

Create the stream, put test records, and watch both consumers:

```powershell
aws kinesis create-stream --stream-name clickstream-input-stream --stream-mode-details StreamMode=ON_DEMAND
aws kinesis put-record --stream-name clickstream-input-stream --partition-key u1 --cli-binary-format raw-in-base64-out --data '{"click_id":"c1","user_id":"u1","ip_address":"1.1.1.1","event_time":"2026-12-01 10:00:00"}'
```

For a burst, loop `put-record` (or use a small Python producer with `boto3.put_records`, 500 records per call) 150 times for one user inside five seconds and watch the Flink job flag it. Delete the stream and the Flink and Redshift resources afterwards: all bill continuously.

## Exercises

1. Add a per-user (ignoring IP) rule and a second threshold.
2. Implement a sliding window (window 5 s, slide 1 s) and show it catches the boundary-straddling burst.
3. Emit a `severity` (clicks over 300 is critical).
4. Add a session-based rule (clicks per session).
5. Write the Terraform for the stream and the Redshift IAM role.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Flink produces nothing | Watermark never advances (idle shards) | Set an idle timeout; send data on all shards |
| Redshift view stays empty | Role not associated, or wrong stream name | Associate the role; the stream name is case-sensitive and quoted |
| `ProvisionedThroughputExceeded` | Too few shards or a hot key | `shards_needed`; better partition key; on-demand mode |
| Every boundary burst missed | Tumbling windows | Use sliding windows |
