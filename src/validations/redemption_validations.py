
from pyspark.sql import functions as F


def validate_redemption_data(df):

    invalid_df = df.filter(
        F.col("member_id").isNull()
        | (F.trim(F.col("member_id")) == "")

        | F.col("txn_id").isNull()
        | (F.trim(F.col("txn_id")) == "")

        | F.col("txn_date").isNull()

        | F.col("partner").isNull()
        | (F.trim(F.col("partner")) == "")

        | F.col("miles_redeemed").isNull()
        | (F.col("miles_redeemed") < 0)

        | F.col("status").isNull()
        | (~F.col("status").isin(
            "COMPLETED",
            "PENDING",
            "CANCELLED"
        ))
    )

    valid_df = df.subtract(invalid_df)

    return valid_df, invalid_df
