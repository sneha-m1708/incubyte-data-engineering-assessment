from pyspark.sql import functions as F
from pyspark.sql import types as T


def get_redemption_schema():

    redemption_schema = T.StructType([

        T.StructField(
            "member_id",
            T.StringType(),
            True
        ),

        T.StructField(
            "feed_date",
            T.StringType(),
            True
        ),

        T.StructField(
            "redemptions",
            T.ArrayType(
                T.StructType([

                    T.StructField(
                        "txn_id",
                        T.StringType(),
                        True
                    ),

                    T.StructField(
                        "txn_date",
                        T.StringType(),
                        True
                    ),

                    T.StructField(
                        "partner",
                        T.StringType(),
                        True
                    ),

                    T.StructField(
                        "miles_redeemed",
                        T.LongType(),
                        True
                    ),

                    T.StructField(
                        "status",
                        T.StringType(),
                        True
                    )

                ]),
                containsNull=True
            ),
            True
        )
    ])

    return redemption_schema


def flatten_redemption_data(raw_df):
    """
    Parse nested redemption JSON and flatten it
    into one row per transaction.
    """

    schema = get_redemption_schema()

    # 1. Parse the original JSON string
    parsed_df = raw_df.withColumn(
        "parsed_json",
        F.from_json(
            F.col("raw_payload"),
            schema
        )
    )

    # 2. Detect malformed JSON documents
    malformed_df = parsed_df.filter(
        F.col("parsed_json").isNull()
    )

    if malformed_df.limit(1).count() > 0:
        raise ValueError(
            "Malformed JSON payload detected"
        )

    # 3. Extract the member-level attributes
    member_df = parsed_df.select(
        F.col("parsed_json.member_id").alias("member_id"),

        F.col("parsed_json.feed_date").alias(
            "feed_date_raw"
        ),

        F.col("parsed_json.redemptions").alias(
            "redemptions"
        ),

        "source_file_name",
        "ingestion_timestamp",
        "batch_id"
    )

    # 4. Explode the nested redemption array
    exploded_df = member_df.select(
        "member_id",
        "feed_date_raw",

        F.explode(
            "redemptions"
        ).alias("redemption"),

        "source_file_name",
        "ingestion_timestamp",
        "batch_id"
    )

    # 5. Extract individual transaction fields
    flattened_df = exploded_df.select(

        F.trim(F.col("member_id")).alias("member_id"),

        F.to_date(
            F.col("feed_date_raw"),
            "yyyyMMdd"
        ).alias("feed_date"),

        F.col("redemption.txn_id").alias("txn_id"),

        F.to_date(
            F.col("redemption.txn_date"),
            "yyyyMMdd"
        ).alias("txn_date"),

        F.col("redemption.partner").alias("partner"),

        F.col("redemption.miles_redeemed").cast(
            "long"
        ).alias("miles_redeemed"),

        F.col("redemption.status").alias("status"),

        "source_file_name",
        "ingestion_timestamp",
        "batch_id"
    )

    return flattened_df


def enrich_redemptions_with_members(
    redemption_df,
    member_df
):
    """
    Enrich redemption transactions with member
    profile attributes using Member ID.
    """

    # Select only required member columns
    member_lookup_df = member_df.select(
        "member_id",
        "member_name",
        "country",
        "tier_code",
        "age",
        "stale_member"
    )

    # LEFT JOIN to retain all redemption transactions
    enriched_df = (
        redemption_df.alias("r")
        .join(
            member_lookup_df.alias("m"),
            F.col("r.member_id") == F.col("m.member_id"),
            "left"
        )
        .select(
            F.col("r.member_id"),
            F.col("m.member_name"),
            F.col("m.country"),
            F.col("m.tier_code"),
            F.col("m.age"),
            F.col("m.stale_member"),

            F.col("r.txn_id"),
            F.col("r.txn_date"),
            F.col("r.partner"),
            F.col("r.miles_redeemed"),
            F.col("r.status"),
            F.col("r.feed_date")
        )
    )

    return enriched_df
