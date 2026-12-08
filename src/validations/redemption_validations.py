
# from pyspark.sql import functions as F


# def validate_redemption_data(df):

#     invalid_df = df.filter(
#         F.col("member_id").isNull()
#         | (F.trim(F.col("member_id")) == "")

#         | F.col("txn_id").isNull()
#         | (F.trim(F.col("txn_id")) == "")

#         | F.col("txn_date").isNull()

#         | F.col("partner").isNull()
#         | (F.trim(F.col("partner")) == "")

#         | F.col("miles_redeemed").isNull()
#         | (F.col("miles_redeemed") < 0)

#         | F.col("status").isNull()
#         | (~F.col("status").isin(
#             "COMPLETED",
#             "PENDING",
#             "CANCELLED"
#         ))
#     )

#     valid_df = df.subtract(invalid_df)

#     return valid_df, invalid_df




from pyspark.sql import functions as F


def validate_redemption_data(df):

    # Normalize string fields.
    df = (
        df
        .withColumn("member_id", F.trim(F.col("member_id")))
        .withColumn("txn_id", F.trim(F.col("txn_id")))
        .withColumn("partner", F.trim(F.col("partner")))
        .withColumn("status", F.upper(F.trim(F.col("status"))))
    )

    # Identify duplicate transaction IDs within this batch.
    duplicate_txns = (
        df
        .filter(
            F.col("txn_id").isNotNull()
            & (F.col("txn_id") != "")
        )
        .groupBy("txn_id")
        .count()
        .filter(F.col("count") > 1)
        .select("txn_id")
        .withColumn("_duplicate_txn", F.lit(True))
    )

    df = df.join(
        duplicate_txns,
        on="txn_id",
        how="left"
    )

    # Build rejection reasons.
    df = df.withColumn(
        "rejection_reasons",
        F.filter(
            F.array(
                F.when(
                    F.col("member_id").isNull()
                    | (F.col("member_id") == ""),
                    F.lit("MEMBER_ID_MISSING")
                ),

                F.when(
                    F.col("txn_id").isNull()
                    | (F.col("txn_id") == ""),
                    F.lit("TRANSACTION_ID_MISSING")
                ),

                F.when(
                    F.col("feed_date").isNull(),
                    F.lit("FEED_DATE_MISSING")
                ),

                F.when(
                    F.col("txn_date").isNull(),
                    F.lit("TRANSACTION_DATE_MISSING")
                ),

                F.when(
                    F.col("partner").isNull()
                    | (F.col("partner") == ""),
                    F.lit("PARTNER_MISSING")
                ),

                F.when(
                    F.col("miles_redeemed").isNull(),
                    F.lit("MILES_REDEEMED_MISSING")
                ),

                F.when(
                    F.col("miles_redeemed") < 0,
                    F.lit("NEGATIVE_MILES_REDEEMED")
                ),

                F.when(
                    F.col("status").isNull()
                    | (F.col("status") == ""),
                    F.lit("STATUS_MISSING")
                ),

                F.when(
                    F.col("_duplicate_txn").isNotNull(),
                    F.lit("DUPLICATE_TRANSACTION_ID")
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
        .drop("_duplicate_txn")
    )

    valid_df = df.filter(F.col("is_valid"))

    invalid_df = df.filter(~F.col("is_valid"))

    return valid_df, invalid_df

