#!/usr/bin/env python3
"""
SkyPoints daily batch pipeline
==============================

Implements assessment Deliverables 1-5 in one PySpark job:
  1. Raw/landing, staging, current-member, country and redemption Delta tables
  2. Age and stale-member derivations
  3. Latest-record-wins member upsert and country routing
  4. JSON redemption flattening and member enrichment
  5. Data quality checks, quarantine outputs and batch report

Run with:
  spark-submit skypoints_daily_job.py \
      --member-file /path/to/member_profile.txt \
      --redemption-file /path/to/redemption.json \
      --batch-id SKYPOINTS_20261208_001 \
      --database skypoints

For Databricks, you can also import this file and call run_pipeline(spark, ...).

Important assessment assumptions:
- The assessment marks Member Name as the key, but Member ID is the practical
  identifier for country movement and redemption joins. The default operational
  key is member_id; obtain business confirmation before production use.
- The sample flat file omits Post_Code although the field specification includes
  it. Both 10-field sample rows and 11-field specification rows are supported.
- DOB defaults to ddMMyyyy because the working notebook parsed 03051985 as
  1985-05-03. Override with --dob-format if the source confirms another format.
- No source update timestamp is defined in the assessment. Ingestion timestamp
  is used as a fallback ordering value only; it cannot reliably order late files.
- Country table names use normalized country values, e.g. member_country_ind.
- Delta Lake must be available in the Spark environment.
"""

import argparse
import re
import sys
from datetime import datetime
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType, LongType
)
from delta.tables import DeltaTable


# ---------------------------------------------------------------------------
# JSON contract
# ---------------------------------------------------------------------------

REDEMPTION_SCHEMA = StructType([
    StructField("member_id", StringType(), True),
    StructField("feed_date", StringType(), True),
    StructField(
        "redemptions",
        ArrayType(
            StructType([
                StructField("txn_id", StringType(), True),
                StructField("txn_date", StringType(), True),
                StructField("partner", StringType(), True),
                StructField("miles_redeemed", LongType(), True),
                StructField("status", StringType(), True),
            ])
        ),
        True,
    ),
])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _table(database: str, name: str) -> str:
    return f"{database}.{name}"


def _safe_identifier(value: str) -> str:
    """Convert a country value into a safe suffix for a Delta table name."""
    cleaned = re.sub(r"[^a-zA-Z0-9_]+", "_", (value or "").strip().lower())
    cleaned = cleaned.strip("_")
    if not cleaned:
        return "unknown"
    return cleaned


def _try_date(column_name: str, date_format: str):
    """
    Parse a date without failing the complete Spark job for a malformed value.
    try_to_timestamp is supported in modern Spark 3.x/4.x distributions.
    """
    return F.expr(
        f"CAST(try_to_timestamp(`{column_name}`, '{date_format}') AS DATE)"
    )


def _ensure_database(spark: SparkSession, database: str) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS `{database}`")


def _ensure_empty_delta_table(df: DataFrame, table_name: str) -> None:
    if not spark_table_exists(df.sparkSession, table_name):
        df.limit(0).write.format("delta").mode("overwrite").saveAsTable(table_name)


def spark_table_exists(spark: SparkSession, table_name: str) -> bool:
    return spark.catalog.tableExists(table_name)


def _append_delta(df: DataFrame, table_name: str) -> None:
    df.write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).saveAsTable(table_name)


def _write_snapshot(df: DataFrame, table_name: str) -> None:
    """
    Demo/report snapshot write. This is deliberately separate from append-only
    raw history and MERGE-based curated tables.
    """
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(table_name)


def _add_rejection_reasons(df: DataFrame, expressions) -> DataFrame:
    return (
        df.withColumn(
            "rejection_reasons",
            F.filter(F.array(*expressions), lambda x: x.isNotNull())
        )
        .withColumn("is_valid", F.size("rejection_reasons") == 0)
    )


# ---------------------------------------------------------------------------
# Deliverable 1: create landing/staging/target tables
# ---------------------------------------------------------------------------

def create_tables(spark: SparkSession, database: str) -> None:
    _ensure_database(spark, database)

    # Raw member landing preserves the original line and file metadata.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {database}.raw_member_landing (
            raw_record STRING,
            source_file_name STRING,
            ingestion_timestamp TIMESTAMP,
            batch_id STRING
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {database}.stg_member (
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
            source_updated_at TIMESTAMP,
            batch_id STRING
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {database}.member_current (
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
            source_updated_at TIMESTAMP,
            batch_id STRING
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {database}.raw_redemption_landing (
            raw_payload STRING,
            source_file_name STRING,
            ingestion_timestamp TIMESTAMP,
            batch_id STRING
        ) USING DELTA
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {database}.fact_redemption (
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
        ) USING DELTA
    """)

    # Validation outputs and audit report are created by the pipeline as needed.


# ---------------------------------------------------------------------------
# Member feed ingestion and parsing
# ---------------------------------------------------------------------------

def ingest_member_file(
    spark: SparkSession,
    member_file: str,
    database: str,
    batch_id: str,
) -> DataFrame:
    """
    Read pipe-delimited source lines. Expected detail records start with |D|.
    Supports:
      10 data fields: no Post_Code (as in assessment sample)
      11 data fields: includes Post_Code (as in field specification)
    """
    now = F.current_timestamp()

    lines = (
        spark.read.text(member_file)
        .select(
            F.col("value").alias("raw_record"),
            F.input_file_name().alias("source_file_name"),
            now.alias("ingestion_timestamp"),
            F.lit(batch_id).alias("batch_id"),
        )
    )

    # Preserve every line in raw landing, including headers and unexpected rows.
    _append_delta(lines, _table(database, "raw_member_landing"))

    details = lines.filter(F.col("raw_record").startswith("|D|"))
    parts = F.split(F.col("raw_record"), r"\|", -1)
    details = details.withColumn("_parts", parts).withColumn(
        "_field_count", F.size("_parts")
    )

    # With leading delimiter and D marker:
    # 10 data fields => array size 12; 11 data fields => array size 13.
    def safe_part(index):
        # Guard array access so malformed short records become validation
        # failures instead of raising an array-index exception.
        return F.when(
            F.col("_field_count") > index,
            F.col("_parts").getItem(index)
        ).otherwise(F.lit(None))

    parsed = details.select(
        "source_file_name", "ingestion_timestamp", "batch_id",
        F.col("_field_count").alias("raw_field_count"),
        safe_part(2).alias("member_name_raw"),
        safe_part(3).alias("member_id_raw"),
        safe_part(4).alias("enrollment_date_raw"),
        safe_part(5).alias("last_flight_date_raw"),
        safe_part(6).alias("tier_code_raw"),
        safe_part(7).alias("agent_name_raw"),
        safe_part(8).alias("state_raw"),
        safe_part(9).alias("country_raw"),
        F.when(F.col("_field_count") == 13, safe_part(10))
         .otherwise(F.lit(None)).alias("post_code_raw"),
        F.when(F.col("_field_count") == 13, safe_part(11))
         .otherwise(safe_part(10)).alias("dob_raw"),
        F.when(F.col("_field_count") == 13, safe_part(12))
         .otherwise(safe_part(11)).alias("active_member_raw"),
    )

    return parsed


def transform_member_data(
    parsed: DataFrame,
    dob_format: str = "ddMMyyyy",
    stale_days: int = 90,
) -> DataFrame:
    """Normalize source columns, parse dates, and derive Age/Stale_Member."""
    df = (
        parsed
        .withColumn("member_name", F.trim("member_name_raw"))
        .withColumn("member_id", F.trim("member_id_raw"))
        .withColumn("tier_code", F.trim("tier_code_raw"))
        .withColumn("agent_name", F.trim("agent_name_raw"))
        .withColumn("state", F.trim("state_raw"))
        .withColumn("country", F.upper(F.trim("country_raw")))
        .withColumn("active_member", F.upper(F.trim("active_member_raw")))
        .withColumn("enrollment_date", _try_date("enrollment_date_raw", "yyyyMMdd"))
        .withColumn("last_flight_date", _try_date("last_flight_date_raw", "yyyyMMdd"))
        .withColumn("dob", _try_date("dob_raw", dob_format))
        .withColumn(
            "post_code",
            F.expr("try_cast(nullif(trim(post_code_raw), '') AS INT)")
        )
        .withColumn("source_file_date", F.lit(None).cast("date"))
        # The assessment does not provide a source update timestamp.
        .withColumn("source_updated_at", F.col("ingestion_timestamp"))
    )

    df = df.withColumn(
        "age",
        F.when(
            F.col("dob").isNotNull(),
            F.floor(F.months_between(F.current_date(), F.col("dob")) / 12).cast("int")
        )
    ).withColumn(
        "stale_member",
        F.when(
            F.col("last_flight_date").isNull(),
            F.lit(None).cast("boolean")
        ).otherwise(F.datediff(F.current_date(), F.col("last_flight_date")) > stale_days)
    )

    return df.select(
        "member_name", "member_id", "enrollment_date", "last_flight_date",
        "tier_code", "agent_name", "state", "country", "post_code", "dob",
        "active_member", "age", "stale_member", "source_file_name",
        "source_file_date", "ingestion_timestamp", "source_updated_at",
        "batch_id",
        # Keep raw values for validation/audit.
        "member_name_raw", "member_id_raw", "enrollment_date_raw",
        "last_flight_date_raw", "dob_raw", "raw_field_count",
    )


# ---------------------------------------------------------------------------
# Deliverable 5: member validations
# ---------------------------------------------------------------------------

def validate_members(
    df: DataFrame,
    member_key: str = "member_id",
) -> DataFrame:
    """
    Mandatory fields from the assessment:
      Member Name, Member ID, Enrollment Date.
    Member Name is marked as Key Column=Y in the PDF. The operational default
    key is member_id due to the member-movement/redemption use cases. Both
    duplicate checks are retained so the discrepancy is visible.
    """
    if member_key not in {"member_id", "member_name"}:
        raise ValueError("member_key must be 'member_id' or 'member_name'")

    key_duplicates = (
        df.filter(F.col(member_key).isNotNull() & (F.trim(F.col(member_key)) != ""))
        .groupBy(F.lower(F.trim(F.col(member_key))).alias("_key"))
        .count()
        .filter(F.col("count") > 1)
        .select("_key")
        .withColumn("_duplicate_configured_key", F.lit(True))
    )

    name_duplicates = (
        df.filter(F.col("member_name").isNotNull() & (F.trim("member_name") != ""))
        .groupBy(F.lower(F.trim("member_name")).alias("_name_key"))
        .count()
        .filter(F.col("count") > 1)
        .select("_name_key")
        .withColumn("_duplicate_member_name", F.lit(True))
    )

    df = (
        df.withColumn("_key", F.lower(F.trim(F.col(member_key))))
        .join(key_duplicates, "_key", "left")
        .drop("_key")
        .withColumn("_name_key", F.lower(F.trim("member_name")))
        .join(name_duplicates, "_name_key", "left")
        .drop("_name_key")
    )

    # Country is optional in the assessment. Missing country is a routing
    # exception, not a mandatory-field failure.
    reasons = [
        F.when(F.col("member_name").isNull() | (F.col("member_name") == ""),
               F.lit("MEMBER_NAME_MISSING")),
        F.when(F.col("member_id").isNull() | (F.col("member_id") == ""),
               F.lit("MEMBER_ID_MISSING")),
        F.when(F.length("member_id") > 18,
               F.lit("MEMBER_ID_EXCEEDS_MAX_LENGTH")),
        F.when(F.col("enrollment_date_raw").isNull() | (F.trim("enrollment_date_raw") == ""),
               F.lit("ENROLLMENT_DATE_MISSING")),
        F.when(F.col("enrollment_date").isNull(),
               F.lit("INVALID_ENROLLMENT_DATE")),
        F.when(
            F.col("last_flight_date_raw").isNotNull()
            & (F.trim("last_flight_date_raw") != "")
            & F.col("last_flight_date").isNull(),
            F.lit("INVALID_LAST_FLIGHT_DATE")
        ),
        F.when(
            F.col("dob_raw").isNotNull()
            & (F.trim("dob_raw") != "")
            & F.col("dob").isNull(),
            F.lit("INVALID_DOB_FORMAT_OR_VALUE")
        ),
        F.when(~F.col("raw_field_count").isin(12, 13),
               F.lit("UNEXPECTED_MEMBER_RECORD_FIELD_COUNT")),
        F.when(F.col("last_flight_date") > F.current_date(),
               F.lit("LAST_FLIGHT_DATE_IN_FUTURE")),
        F.when(F.col("dob") > F.current_date(),
               F.lit("DOB_IN_FUTURE")),
        F.when(F.col("enrollment_date") > F.current_date(),
               F.lit("ENROLLMENT_DATE_IN_FUTURE")),
        F.when(F.length("country") > 5,
               F.lit("COUNTRY_EXCEEDS_MAX_LENGTH")),
        F.when(F.length("tier_code") > 5,
               F.lit("TIER_CODE_EXCEEDS_MAX_LENGTH")),
        F.when(F.length("state") > 5,
               F.lit("STATE_EXCEEDS_MAX_LENGTH")),
        F.when(F.length("agent_name") > 255,
               F.lit("AGENT_NAME_EXCEEDS_MAX_LENGTH")),
        F.when(F.col("post_code") < 0,
               F.lit("INVALID_POST_CODE")),
        F.when(F.col("_duplicate_configured_key").isNotNull(),
               F.lit("DUPLICATE_CONFIGURED_MEMBER_KEY")),
        F.when(F.col("_duplicate_member_name").isNotNull(),
               F.lit("DUPLICATE_MEMBER_NAME_AS_SOURCE_SPEC_KEY")),
    ]

    return (
        _add_rejection_reasons(df, reasons)
        .drop("_duplicate_configured_key", "_duplicate_member_name")
    )


# ---------------------------------------------------------------------------
# Deliverable 3: latest record wins and country routing
# ---------------------------------------------------------------------------

def _merge_members(
    spark: SparkSession,
    incoming: DataFrame,
    database: str,
    member_key: str,
) -> None:
    target_name = _table(database, "member_current")
    if not spark_table_exists(spark, target_name):
        incoming.write.format("delta").mode("overwrite").saveAsTable(target_name)
        return

    # Preserve previous country values so moved members can be deleted
    # from their old country table before the new country snapshot is merged.
    current = spark.table(target_name)
    previous = current.select(
        F.col(member_key).alias("_merge_key"),
        F.col("country").alias("_old_country"),
    )
    moved = (
        incoming.alias("n")
        .join(previous.alias("p"),
              F.col(f"n.{member_key}") == F.col("p._merge_key"), "inner")
        .filter(
            F.coalesce(F.col("n.country"), F.lit("")) !=
            F.coalesce(F.col("p._old_country"), F.lit(""))
        )
        .select(F.col(f"n.{member_key}").alias(member_key),
                F.col("p._old_country").alias("old_country"))
        .dropDuplicates([member_key, "old_country"])
    )

    for row in moved.select("old_country").distinct().collect():
        old_country = row["old_country"]
        if old_country:
            old_table = _table(
                database, f"member_country_{_safe_identifier(old_country)}"
            )
            if spark_table_exists(spark, old_table):
                keys = moved.filter(F.col("old_country") == old_country).select(member_key)
                temp_view = f"moved_keys_{_safe_identifier(old_country)}"
                keys.createOrReplaceTempView(temp_view)
                DeltaTable.forName(spark, old_table).delete(
                    f"`{member_key}` IN (SELECT `{member_key}` FROM `{temp_view}`)"
                )

    # Canonical current member upsert; only newer records can overwrite.
    delta_target = DeltaTable.forName(spark, target_name)
    condition = f"t.`{member_key}` = s.`{member_key}`"
    update_guard = """
        s.source_updated_at >= t.source_updated_at
        OR t.source_updated_at IS NULL
    """
    (
        delta_target.alias("t")
        .merge(incoming.alias("s"), condition)
        .whenMatchedUpdateAll(condition=update_guard)
        .whenNotMatchedInsertAll()
        .execute()
    )


def _route_country_tables(
    spark: SparkSession,
    current_members: DataFrame,
    database: str,
    member_key: str,
) -> None:
    """
    Materialize country-specific Delta tables from canonical current members.
    The number of country codes is expected to be small, so collecting distinct
    country codes (not member rows) is safe.
    """
    countries = [
        r["country"] for r in
        current_members.filter(F.col("country").isNotNull())
        .select("country").distinct().collect()
    ]

    for country in countries:
        table_name = _table(
            database, f"member_country_{_safe_identifier(country)}"
        )
        country_df = current_members.filter(F.col("country") == country)

        if not spark_table_exists(spark, table_name):
            country_df.write.format("delta").mode("overwrite").saveAsTable(table_name)
        else:
            target = DeltaTable.forName(spark, table_name)
            (
                target.alias("t")
                .merge(
                    country_df.alias("s"),
                    f"t.`{member_key}` = s.`{member_key}`"
                )
                .whenMatchedUpdateAll(
                    condition=(
                        "s.source_updated_at >= t.source_updated_at "
                        "OR t.source_updated_at IS NULL"
                    )
                )
                .whenNotMatchedInsertAll()
                .execute()
            )


# ---------------------------------------------------------------------------
# Redemption feed ingestion, flattening and validations
# ---------------------------------------------------------------------------

def ingest_redemption_file(
    spark: SparkSession,
    redemption_file: str,
    database: str,
    batch_id: str,
) -> DataFrame:
    raw = (
        spark.read.option("wholetext", "true").text(redemption_file)
        .select(
            F.col("value").alias("raw_payload"),
            F.input_file_name().alias("source_file_name"),
            F.current_timestamp().alias("ingestion_timestamp"),
            F.lit(batch_id).alias("batch_id"),
        )
    )
    _append_delta(raw, _table(database, "raw_redemption_landing"))
    return raw


def parse_and_flatten_redemptions(raw: DataFrame):
    parsed = raw.withColumn(
        "parsed_json",
        F.from_json(F.col("raw_payload"), REDEMPTION_SCHEMA)
    )

    malformed = parsed.filter(F.col("parsed_json").isNull())
    empty = parsed.filter(
        F.col("parsed_json").isNotNull()
        & (
            F.col("parsed_json.redemptions").isNull()
            | (F.size("parsed_json.redemptions") == 0)
        )
    )
    valid_payloads = parsed.filter(
        F.col("parsed_json").isNotNull()
        & F.col("parsed_json.redemptions").isNotNull()
        & (F.size("parsed_json.redemptions") > 0)
    )

    flattened = (
        valid_payloads
        .select(
            F.col("parsed_json.member_id").alias("member_id"),
            F.to_date(F.col("parsed_json.feed_date"), "yyyyMMdd").alias("feed_date"),
            F.explode("parsed_json.redemptions").alias("r"),
            "source_file_name", "ingestion_timestamp", "batch_id",
        )
        .select(
            F.trim("member_id").alias("member_id"),
            "feed_date",
            F.trim(F.col("r.txn_id")).alias("txn_id"),
            F.to_date(F.col("r.txn_date"), "yyyyMMdd").alias("txn_date"),
            F.trim(F.col("r.partner")).alias("partner"),
            F.col("r.miles_redeemed").cast("long").alias("miles_redeemed"),
            F.upper(F.trim(F.col("r.status"))).alias("status"),
            "source_file_name", "ingestion_timestamp", "batch_id",
        )
    )

    return flattened, malformed, empty, valid_payloads


def validate_redemptions(df: DataFrame):
    duplicate_txns = (
        df.filter(F.col("txn_id").isNotNull() & (F.col("txn_id") != ""))
        .groupBy("txn_id").count()
        .filter(F.col("count") > 1)
        .select("txn_id")
        .withColumn("_duplicate_txn", F.lit(True))
    )

    df = df.join(duplicate_txns, "txn_id", "left")

    reasons = [
        F.when(F.col("member_id").isNull() | (F.col("member_id") == ""),
               F.lit("MEMBER_ID_MISSING")),
        F.when(F.col("txn_id").isNull() | (F.col("txn_id") == ""),
               F.lit("TRANSACTION_ID_MISSING")),
        F.when(F.col("feed_date").isNull(), F.lit("INVALID_OR_MISSING_FEED_DATE")),
        F.when(F.col("txn_date").isNull(), F.lit("INVALID_OR_MISSING_TRANSACTION_DATE")),
        F.when(F.col("partner").isNull() | (F.col("partner") == ""),
               F.lit("PARTNER_MISSING")),
        F.when(F.col("miles_redeemed").isNull(), F.lit("MILES_REDEEMED_MISSING")),
        F.when(F.col("miles_redeemed") < 0, F.lit("NEGATIVE_MILES_REDEEMED")),
        F.when(F.col("status").isNull() | (F.col("status") == ""),
               F.lit("STATUS_MISSING")),
        F.when(F.col("_duplicate_txn").isNotNull(),
               F.lit("DUPLICATE_TRANSACTION_ID_IN_BATCH")),
    ]

    return _add_rejection_reasons(df, reasons).drop("_duplicate_txn")


def split_unmatched_redemptions(
    valid_redemptions: DataFrame,
    member_current: DataFrame,
):
    member_ids = member_current.select("member_id").dropDuplicates()
    unmatched = (
        valid_redemptions.join(member_ids, "member_id", "left_anti")
        .withColumn(
            "rejection_reasons",
            F.array(F.lit("MEMBER_PROFILE_NOT_FOUND"))
        )
        .withColumn("is_valid", F.lit(False))
    )
    matched = valid_redemptions.join(member_ids, "member_id", "inner")
    return matched, unmatched


# ---------------------------------------------------------------------------
# Audit report and output persistence
# ---------------------------------------------------------------------------

def _metric_row(
    df: DataFrame,
    feed_type: str,
    total_expr: Optional[str] = None,
) -> DataFrame:
    return df.agg(F.count("*").alias("record_count")).select(
        F.lit(feed_type).alias("feed_type"),
        F.col("record_count").alias("record_count"),
    )


def create_quality_report(
    valid_members: DataFrame,
    invalid_members: DataFrame,
    routing_exceptions: DataFrame,
    valid_redemptions: DataFrame,
    invalid_redemptions: DataFrame,
    unmatched_redemptions: DataFrame,
    batch_id: str,
) -> DataFrame:
    rows = []
    definitions = [
        ("MEMBER_VALID", valid_members),
        ("MEMBER_INVALID", invalid_members),
        ("MEMBER_ROUTING_EXCEPTION", routing_exceptions),
        ("REDEMPTION_VALID_AND_MATCHED", valid_redemptions),
        ("REDEMPTION_INVALID", invalid_redemptions),
        ("REDEMPTION_UNMATCHED_MEMBER", unmatched_redemptions),
    ]
    for name, frame in definitions:
        rows.append(
            frame.agg(F.count("*").alias("record_count"))
            .select(
                F.lit(batch_id).alias("batch_id"),
                F.lit(name).alias("metric"),
                F.col("record_count"),
                F.current_timestamp().alias("reported_at"),
            )
        )

    report = rows[0]
    for row in rows[1:]:
        report = report.unionByName(row)
    return report


def persist_outputs(
    spark: SparkSession,
    database: str,
    batch_id: str,
    valid_members: DataFrame,
    invalid_members: DataFrame,
    routing_exceptions: DataFrame,
    valid_redemptions: DataFrame,
    invalid_redemptions: DataFrame,
    unmatched_redemptions: DataFrame,
    matched_redemptions: DataFrame,
    malformed_json: DataFrame,
    empty_payloads: DataFrame,
    quality_report: DataFrame,
) -> None:
    # Append batch outputs so historical batches are not overwritten.
    outputs = [
        (valid_members, "validated_members"),
        (invalid_members, "quarantined_members"),
        (routing_exceptions, "member_routing_exceptions"),
        (valid_redemptions, "validated_redemptions"),
        (invalid_redemptions, "quarantined_redemptions"),
        (unmatched_redemptions, "unmatched_redemptions"),
        (matched_redemptions, "matched_redemptions"),
        (malformed_json, "malformed_redemption_json"),
        (empty_payloads, "empty_redemption_payloads"),
        (quality_report, "data_quality_report"),
    ]
    for df, name in outputs:
        _append_delta(df, _table(database, name))


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

def run_pipeline(
    spark: SparkSession,
    member_file: str,
    redemption_file: str,
    batch_id: str,
    database: str = "skypoints",
    member_key: str = "member_id",
    dob_format: str = "ddMMyyyy",
    stale_days: int = 90,
) -> None:
    if not batch_id or not batch_id.strip():
        raise ValueError("batch_id must be a non-empty unique batch identifier")

    create_tables(spark, database)

    # Prevent accidental reprocessing of a completed batch ID. Raw landing and
    # append-only outputs are retained by batch, so a rerun must use a new ID
    # only when it is genuinely a new/reconciled batch.
    audit_table = _table(database, "data_quality_report")
    if spark_table_exists(spark, audit_table):
        already_processed = (
            spark.table(audit_table)
            .filter(F.col("batch_id") == batch_id)
            .limit(1)
            .count() > 0
        )
        if already_processed:
            raise ValueError(
                f"Batch ID {batch_id} already exists in {audit_table}; "
                "refusing to append duplicate outputs."
            )

    print(f"[1/8] Starting SkyPoints batch: {batch_id}")

    # Member feed: raw -> parsed -> staged -> validated.
    parsed_members = ingest_member_file(
        spark, member_file, database, batch_id
    )
    transformed_members = transform_member_data(
        parsed_members, dob_format=dob_format, stale_days=stale_days
    )

    # Store staging rows (including rows that may fail validation).
    _append_delta(
        transformed_members.drop(
            "member_name_raw", "member_id_raw", "enrollment_date_raw",
            "last_flight_date_raw", "dob_raw", "raw_field_count"
        ),
        _table(database, "stg_member"),
    )

    validated_members = validate_members(
        transformed_members, member_key=member_key
    )
    valid_member_records = validated_members.filter(F.col("is_valid"))
    invalid_members = validated_members.filter(~F.col("is_valid"))

    # Country is optional in source specification, but needed for routing.
    routing_exceptions = valid_member_records.filter(
        F.col("country").isNull() | (F.col("country") == "")
    )
    routable_members = valid_member_records.filter(
        F.col("country").isNotNull() & (F.col("country") != "")
    )

    print("[2/8] Member validations complete")

    # Latest record wins within the current incoming batch.
    # If the source supplies a true source_updated_at, map it into this field.
    window = (
        __import__("pyspark").sql.Window
        .partitionBy(member_key)
        .orderBy(
            F.col("source_updated_at").desc_nulls_last(),
            F.col("ingestion_timestamp").desc_nulls_last(),
            F.col("batch_id").desc(),
        )
    )
    latest_members = (
        routable_members
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    curated_member_columns = [
        "member_name", "member_id", "enrollment_date", "last_flight_date",
        "tier_code", "agent_name", "state", "country", "post_code", "dob",
        "active_member", "age", "stale_member", "source_file_name",
        "source_file_date", "ingestion_timestamp", "source_updated_at", "batch_id",
    ]
    latest_members_for_merge = latest_members.select(*curated_member_columns)
    _merge_members(spark, latest_members_for_merge, database, member_key)
    current_members = spark.table(_table(database, "member_current"))
    _route_country_tables(spark, current_members, database, member_key)

    print("[3/8] Member current table and country tables updated")

    # Redemption feed: raw -> parse -> flatten -> validate.
    raw_redemptions = ingest_redemption_file(
        spark, redemption_file, database, batch_id
    )
    (
        flattened_redemptions,
        malformed_json,
        empty_payloads,
        valid_payloads,
    ) = parse_and_flatten_redemptions(raw_redemptions)

    validated_redemptions = validate_redemptions(flattened_redemptions)
    valid_redemption_records = validated_redemptions.filter(F.col("is_valid"))
    invalid_redemptions = validated_redemptions.filter(~F.col("is_valid"))

    matched_redemptions, unmatched_redemptions = split_unmatched_redemptions(
        valid_redemption_records, current_members
    )

    # Fact table contains structurally valid transactions, including those
    # whose member profile is currently unmatched; exceptions are separate.
    # Only matched records are enriched for the profile-facing output.
    fact_columns = [
        "member_id", "feed_date", "txn_id", "txn_date", "partner",
        "miles_redeemed", "status", "source_file_name",
        "ingestion_timestamp", "batch_id",
    ]
    valid_redemption_records.select(*fact_columns).write.format("delta").mode(
        "append"
    ).saveAsTable(_table(database, "fact_redemption"))

    enriched = matched_redemptions.alias("r").join(
        current_members.select(
            "member_id", "member_name", "country", "tier_code", "age",
            "stale_member"
        ).alias("m"),
        on="member_id",
        how="left",
    )
    _append_delta(enriched, _table(database, "redemption_member_enriched"))

    print("[4/8] Redemption parsing, validation and enrichment complete")

    quality_report = create_quality_report(
        valid_member_records,
        invalid_members,
        routing_exceptions,
        valid_redemption_records,
        invalid_redemptions,
        unmatched_redemptions,
        batch_id,
    )

    persist_outputs(
        spark=spark,
        database=database,
        batch_id=batch_id,
        valid_members=valid_member_records,
        invalid_members=invalid_members,
        routing_exceptions=routing_exceptions,
        valid_redemptions=valid_redemption_records,
        invalid_redemptions=invalid_redemptions,
        unmatched_redemptions=unmatched_redemptions,
        matched_redemptions=matched_redemptions,
        malformed_json=malformed_json,
        empty_payloads=empty_payloads,
        quality_report=quality_report,
    )

    print("[5/8] Batch outputs and quality report persisted")
    print("[6/8] Batch quality report:")
    quality_report.show(truncate=False)

    print("[7/8] Current member counts by country:")
    current_members.groupBy("country").count().orderBy("country").show(
        truncate=False
    )

    print("[8/8] SkyPoints batch completed successfully")


def parse_args():
    parser = argparse.ArgumentParser(
        description="Run the SkyPoints daily PySpark ETL pipeline."
    )
    parser.add_argument("--member-file", required=True,
                        help="Path to daily pipe-delimited member profile file")
    parser.add_argument("--redemption-file", required=True,
                        help="Path to daily partner redemption JSON file")
    parser.add_argument("--batch-id", required=True,
                        help="Unique ID for this daily run; use a new ID per batch")
    parser.add_argument("--database", default="skypoints")
    parser.add_argument(
        "--member-key",
        choices=["member_id", "member_name"],
        default="member_id",
        help="Business key to use for latest-wins processing; default member_id"
    )
    parser.add_argument(
        "--dob-format",
        default="ddMMyyyy",
        help="Spark date format for DOB; default ddMMyyyy based on current notebook"
    )
    parser.add_argument("--stale-days", type=int, default=90)
    parser.add_argument("--app-name", default="SkyPoints-Daily-ETL")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = (
        SparkSession.builder
        .appName(args.app_name)
        .getOrCreate()
    )

    try:
        run_pipeline(
            spark=spark,
            member_file=args.member_file,
            redemption_file=args.redemption_file,
            batch_id=args.batch_id,
            database=args.database,
            member_key=args.member_key,
            dob_format=args.dob_format,
            stale_days=args.stale_days,
        )
    except Exception as exc:
        print(f"SkyPoints batch failed: {exc}", file=sys.stderr)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
