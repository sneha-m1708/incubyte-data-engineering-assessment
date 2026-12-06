
CREATE DATABASE IF NOT EXISTS skypoints;

-- 1. Raw Member Landing Table

CREATE TABLE IF NOT EXISTS skypoints.raw_member_landing (
    raw_record STRING,
    source_file_name STRING,
    file_date DATE,
    ingestion_timestamp TIMESTAMP,
    batch_id STRING,
    record_type STRING,
    load_status STRING
)
USING DELTA;


-- 2. Raw Redemption Landing Table

CREATE TABLE IF NOT EXISTS skypoints.raw_redemption_landing (
    raw_payload STRING,
    source_file_name STRING,
    file_date DATE,
    ingestion_timestamp TIMESTAMP,
    batch_id STRING,
    load_status STRING
)
USING DELTA;


-- 3. Staging Member Table

CREATE TABLE IF NOT EXISTS skypoints.stg_member (
    member_name STRING,
    member_id STRING,
    enrollment_date DATE,
    last_flight_date DATE,
    tier_code STRING,
    agent_name STRING,
    state STRING,
    country STRING,
    post_code INT,
    dob DATE,
    active_member STRING,

    age INT,
    stale_member BOOLEAN,

    source_file_name STRING,
    source_file_date DATE,
    ingestion_timestamp TIMESTAMP,
    batch_id STRING
)
USING DELTA;
