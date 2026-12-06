from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def create_spark_session(app_name="SkyPoints-ETL"):

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    return spark