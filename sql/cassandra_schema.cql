CREATE KEYSPACE IF NOT EXISTS logs
WITH replication = {
  'class': 'SimpleStrategy',
  'replication_factor': 1
};

CREATE TABLE IF NOT EXISTS logs.tracking_raw_kafka (
    id text PRIMARY KEY,
    create_time text,
    custom_track text,
    job_id text,
    campaign_id text,
    group_id text,
    publisher_id text,
    bid double,
    ts timestamp,
    uid text,
    device_type text,
    utm_source text
);