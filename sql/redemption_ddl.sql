
CREATE TABLE IF NOT EXISTS
skypoints.fact_redemption
(
    member_id STRING,
    feed_date DATE,

    txn_id STRING,
    txn_date DATE,

    partner STRING,
    miles_redeemed BIGINT,
    status STRING,

    source_file_name STRING,
    ingestion_timestamp TIMESTAMP,
    batch_id STRING
)
USING DELTA;
