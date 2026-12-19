SELECT
  user_id,
  ip_address,
  COUNT(click_id) AS click_count,
  TUMBLE_END(event_time, INTERVAL '5' SECOND) AS window_end
FROM clickstream_kinesis
GROUP BY user_id, ip_address, TUMBLE(event_time, INTERVAL '5' SECOND)
HAVING COUNT(click_id) > 100;
