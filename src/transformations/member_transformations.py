from pyspark.sql import functions as F


def transform_member_data(
    raw_df,
    as_of_date,
    dob_format="ddMMyyyy"
):
    """
    Parse raw member records, calculate derived
    columns and prepare the staging dataset.

    DOB format is provisional and must be confirmed
    with the source system.
    """

    # 1. Select only detail records
    detail_df = raw_df.filter(
        F.col("record_type") == "D"
    )

    # 2. Split the original record
    parsed_df = detail_df.withColumn(
        "tokens",
        F.split(F.col("raw_record"), r"\|")
    )

    malformed_records = parsed_df.filter(
        F.size("tokens") != 12
    )

    if malformed_records.limit(1).count() > 0:
        raise ValueError(
            "Malformed member records detected. "
            "Expected 12 tokens per detail record."
        )

    # 3. Extract source fields
    member_df = parsed_df.select(
        F.trim(F.element_at("tokens", 3))
            .alias("member_name"),

        F.trim(F.element_at("tokens", 4))
            .alias("member_id"),

        F.trim(F.element_at("tokens", 5))
            .alias("enrollment_date_raw"),

        F.trim(F.element_at("tokens", 6))
            .alias("last_flight_date_raw"),

        F.trim(F.element_at("tokens", 7))
            .alias("tier_code"),

        F.trim(F.element_at("tokens", 8))
            .alias("agent_name"),

        F.trim(F.element_at("tokens", 9))
            .alias("state"),

        F.trim(F.element_at("tokens", 10))
            .alias("country"),

        # Post Code is absent from the supplied sample
        F.lit(None).cast("int").alias("post_code"),

        F.trim(F.element_at("tokens", 11))
            .alias("dob_raw"),

        F.trim(F.element_at("tokens", 12))
            .alias("active_member"),

        F.col("source_file_name"),
        F.col("file_date").alias("source_file_date"),
        F.col("ingestion_timestamp"),
        F.col("batch_id"),

        # Preserve original record for traceability
        F.col("raw_record")
    )

    # 4. Convert string dates into DATE
    typed_df = (
        member_df
        .withColumn(
            "enrollment_date",
            F.to_date(
                F.col("enrollment_date_raw"),
                "yyyyMMdd"
            )
        )
        .withColumn(
            "last_flight_date",
            F.to_date(
                F.col("last_flight_date_raw"),
                "yyyyMMdd"
            )
        )
        .withColumn(
            "dob",
            F.to_date(
                F.col("dob_raw"),
                dob_format
            )
        )
    )

    # 5. Define the processing date
    as_of = F.to_date(
        F.lit(as_of_date),
        "yyyy-MM-dd"
    )

    # 6. Calculate age in completed years
    typed_df = typed_df.withColumn(
        "age",
        F.when(
            F.col("dob").isNull()
            | (F.col("dob") > as_of),
            F.lit(None).cast("int")
        ).otherwise(
            F.floor(
                F.months_between(
                    as_of,
                    F.col("dob")
                ) / 12
            ).cast("int")
        )
    )

    # 7. Calculate stale member flag
    typed_df = typed_df.withColumn(
        "stale_member",
        F.when(
            F.col("last_flight_date").isNull(),
            F.lit(None).cast("boolean")
        ).otherwise(
            F.datediff(
                as_of,
                F.col("last_flight_date")
            ) > 90
        )
    )

    # 8. Select final staging columns
    staging_df = typed_df.select(
        "member_name",
        "member_id",
        "enrollment_date",
        "last_flight_date",
        "tier_code",
        "agent_name",
        "state",
        "country",
        "post_code",
        "dob",
        "active_member",
        "age",
        "stale_member",
        "source_file_name",
        "source_file_date",
        "ingestion_timestamp",
        "batch_id"
    )

    return staging_df