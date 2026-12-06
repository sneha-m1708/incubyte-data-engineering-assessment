from pyspark.sql import functions as F


def ingest_redemption_file(
    spark,
    file_path,
    batch_id
):
    """
    Ingest complete JSON documents into raw landing.

    Preserves original JSON payload and attaches
    ingestion metadata.
    """

    # Read the entire JSON document as one string
    # source_df = (
    #     spark.read
    #     .option("wholetext", True)
    #     .text(file_path)
    # )
    rdd = spark.sparkContext.wholeTextFiles(file_path)
    df = rdd.toDF(["file_path", "value"])
    source_df = df.select("value")

    # Attach ingestion metadata
    raw_df = source_df.select(
        F.col("value").alias("raw_payload"),

        F.regexp_extract(
            F.input_file_name(),
            r"([^/]+)$",
            1
        ).alias("source_file_name"),

        F.lit(None).cast("date").alias("file_date"),

        F.current_timestamp().alias(
            "ingestion_timestamp"
        ),

        F.lit(batch_id).alias("batch_id"),

        F.lit("LOADED").alias("load_status")
    )

    # Basic empty-payload check
    if raw_df.filter(
        F.col("raw_payload").isNull()
        | (F.trim(F.col("raw_payload")) == "")
    ).limit(1).count() > 0:

        raise ValueError("Empty JSON payload detected")

    # Demonstration load only.
    # Production implementation should use batch-aware
    # append/MERGE and duplicate-file protection.
    (
        raw_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable("skypoints.raw_redemption_landing")
    )

    print("Redemption raw ingestion completed")

    return raw_df