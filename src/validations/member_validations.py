
from pyspark.sql import functions as F


def validate_member_records(df):
    """
    Validate member profile records.

    Expected input:
    - enrollment_date: DateType
    - last_flight_date: DateType
    - dob: DateType
    - post_code: IntegerType (nullable)

    Member Name is checked as the key because the assessment
    specification marks it as the key column.
    """

    # Normalize string columns only.
    df = (
        df
        .withColumn("member_name", F.trim(F.col("member_name")))
        .withColumn("member_id", F.trim(F.col("member_id")))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn("tier_code", F.trim(F.col("tier_code")))
        .withColumn("agent_name", F.trim(F.col("agent_name")))
        .withColumn("state", F.trim(F.col("state")))
        .withColumn("active_member", F.upper(F.trim(F.col("active_member"))))
    )

    # Find duplicate Member Names (case-insensitive).
    duplicate_names = (
        df
        .filter(
            F.col("member_name").isNotNull()
            & (F.col("member_name") != "")
        )
        .groupBy(F.lower(F.col("member_name")).alias("_name_key"))
        .count()
        .filter(F.col("count") > 1)
        .select("_name_key")
        .withColumn("_duplicate_member_name", F.lit(True))
    )

    df = (
        df
        .withColumn("_name_key", F.lower(F.col("member_name")))
        .join(duplicate_names, on="_name_key", how="left")
        .drop("_name_key")
    )

    # Build rejection reasons.
    df = df.withColumn(
        "rejection_reasons",
        F.filter(
            F.array(
                # Mandatory fields
                F.when(
                    F.col("member_name").isNull()
                    | (F.col("member_name") == ""),
                    F.lit("MEMBER_NAME_MISSING")
                ),

                F.when(
                    F.col("member_id").isNull()
                    | (F.col("member_id") == ""),
                    F.lit("MEMBER_ID_MISSING")
                ),

                F.when(
                    F.length("member_id") > 18,
                    F.lit("MEMBER_ID_EXCEEDS_MAX_LENGTH")
                ),

                F.when(
                    F.col("enrollment_date").isNull(),
                    F.lit("ENROLLMENT_DATE_MISSING_OR_INVALID")
                ),

                # Optional date fields: null is allowed.
                F.when(
                    F.col("last_flight_date") > F.current_date(),
                    F.lit("LAST_FLIGHT_DATE_IN_FUTURE")
                ),

                F.when(
                    F.col("dob") > F.current_date(),
                    F.lit("DOB_IN_FUTURE")
                ),

                F.when(
                    F.col("enrollment_date").isNotNull()
                    & (F.col("enrollment_date") > F.current_date()),
                    F.lit("ENROLLMENT_DATE_IN_FUTURE")
                ),

                # Country and other field lengths
                F.when(
                    F.col("country").isNull()
                    | (F.col("country") == ""),
                    F.lit("COUNTRY_MISSING")
                ),

                F.when(
                    F.length("country") > 5,
                    F.lit("COUNTRY_EXCEEDS_MAX_LENGTH")
                ),

                F.when(
                    F.length("tier_code") > 5,
                    F.lit("TIER_CODE_EXCEEDS_MAX_LENGTH")
                ),

                F.when(
                    F.length("state") > 5,
                    F.lit("STATE_EXCEEDS_MAX_LENGTH")
                ),

                F.when(
                    F.length("agent_name") > 255,
                    F.lit("AGENT_NAME_EXCEEDS_MAX_LENGTH")
                ),

                # Post code is an integer in your current schema.
                F.when(
                    F.col("post_code") < 0,
                    F.lit("INVALID_POST_CODE")
                ),

                # Key uniqueness as specified in the assessment.
                F.when(
                    F.col("_duplicate_member_name").isNotNull(),
                    F.lit("DUPLICATE_MEMBER_NAME_KEY")
                )
            ),
            lambda reason: reason.isNotNull()
        )
    )

    df = (
        df
        .withColumn(
            "is_valid",
            F.size("rejection_reasons") == 0
        )
        .drop("_duplicate_member_name")
    )

    return df
