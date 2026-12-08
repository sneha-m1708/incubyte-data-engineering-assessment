from pyspark.sql import functions as F

from src.validations.redemption_validations import (
    validate_redemption_data
)


def test_valid_redemption(spark):

    df = spark.createDataFrame(
        [
            (
                "223457",
                "RX10091",
                "2024-01-15",
                "2024-01-10",
                "AeroLink",
                12000,
                "COMPLETED"
            )
        ],
        """
        member_id STRING,
        txn_id STRING,
        feed_date STRING,
        txn_date STRING,
        partner STRING,
        miles_redeemed LONG,
        status STRING
        """
    )

    df = (
        df
        .withColumn("feed_date", F.to_date("feed_date"))
        .withColumn("txn_date", F.to_date("txn_date"))
    )

    valid_df, invalid_df = validate_redemption_data(df)

    assert valid_df.count() == 1
    assert invalid_df.count() == 0


def test_negative_miles_are_rejected(spark):

    df = spark.createDataFrame(
        [
            (
                "223457",
                "RX10093",
                "2024-01-15",
                "2024-01-10",
                "AeroLink",
                -500,
                "COMPLETED"
            )
        ],
        """
        member_id STRING,
        txn_id STRING,
        feed_date STRING,
        txn_date STRING,
        partner STRING,
        miles_redeemed LONG,
        status STRING
        """
    )

    df = (
        df
        .withColumn("feed_date", F.to_date("feed_date"))
        .withColumn("txn_date", F.to_date("txn_date"))
    )

    valid_df, invalid_df = validate_redemption_data(df)

    assert valid_df.count() == 0
    assert invalid_df.count() == 1

    reasons = invalid_df.first()["rejection_reasons"]

    assert "NEGATIVE_MILES_REDEEMED" in reasons