CREATE EXTERNAL SCHEMA kds FROM KINESIS IAM_ROLE 'arn:aws:iam::<account>:role/redshift-streaming';

CREATE MATERIALIZED VIEW clickstream_mv AUTO REFRESH YES AS
SELECT approximate_arrival_timestamp,
       JSON_PARSE(kinesis_data) AS payload
FROM kds."clickstream-input-stream";
