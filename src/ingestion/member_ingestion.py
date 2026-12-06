from pyspark.sql import functions as F


def ingest_member_file(
    spark,
    file_path,
    batch_id
):
    """
    Read the source member flat file and load
    original records into the raw landing table.
    """

    # Read every source line without parsing its fields
    source_df = spark.read.text(file_path)

    # Preserve the original record and attach metadata
    raw_df = source_df.select(
        F.col("value").alias("raw_record"),

        F.regexp_extract(
            F.input_file_name(),
            r"([^/]+)$",
            1
        ).alias("source_file_name"),

        # Source file date is not provided in the sample
        F.lit(None).cast("date").alias("file_date"),

        F.current_timestamp().alias(
            "ingestion_timestamp"
        ),

        F.lit(batch_id).alias("batch_id"),

        F.element_at(
            F.split(F.col("value"), r"\|"),
            2
        ).alias("record_type"),

        F.lit("LOADED").alias("load_status")
    )

    # Ignore empty lines
    raw_df = raw_df.filter(
        F.col("raw_record").isNotNull()
        & (F.trim(F.col("raw_record")) != "")
    )

    # Reproducible demo load.
    # Production should use batch-aware idempotent writes.
    (
        raw_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable("skypoints.raw_member_landing")
    )

    print("Raw member landing completed")

    return raw_df
