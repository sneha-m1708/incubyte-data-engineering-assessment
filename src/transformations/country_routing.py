from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable


def get_latest_member_records(member_df):
    """
    Select the latest record for each member.

    Ordering:
    1. Source update timestamp DESC
    2. Ingestion timestamp DESC
    3. Batch ID DESC as a deterministic tie-breaker

    The source update timestamp must be authoritative.
    """

    # Validate required fields
    required_columns = [
        "member_id",
        "country",
        "source_updated_at",
        "ingestion_timestamp",
        "batch_id"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in member_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Reject records without a usable business key
    # or authoritative update timestamp
    invalid_df = member_df.filter(
        F.col("member_id").isNull()
        | (F.trim(F.col("member_id")) == "")
        | F.col("source_updated_at").isNull()
    )

    if invalid_df.limit(1).count() > 0:
        raise ValueError(
            "Invalid records: Member ID or "
            "source_updated_at is missing"
        )

    # Define the window
    member_window = (
        Window
        .partitionBy("member_id")
        .orderBy(
            F.col("source_updated_at").desc(),
            F.col("ingestion_timestamp").desc_nulls_last(),
            F.col("batch_id").desc()
        )
    )

    # Assign row numbers
    ranked_df = member_df.withColumn(
        "row_number",
        F.row_number().over(member_window)
    )

    # Keep only the latest record
    latest_df = (
        ranked_df
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )

    return latest_df


def upsert_member_current(spark, latest_df):

    target = DeltaTable.forName(
        spark,
        "skypoints.member_current"
    )

    merge_condition = """
        target.member_id = source.member_id
    """

    # Update only when the incoming record is newer.
    # Equal timestamps use ingestion timestamp and
    # batch ID as secondary ordering fields.
    newer_record_condition = """
        source.source_updated_at > target.source_updated_at

        OR (
            source.source_updated_at = target.source_updated_at
            AND source.ingestion_timestamp >
                target.ingestion_timestamp
        )

        OR (
            source.source_updated_at = target.source_updated_at
            AND source.ingestion_timestamp =
                target.ingestion_timestamp
            AND source.batch_id > target.batch_id
        )
    """

    (
        target.alias("target")
        .merge(
            latest_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll(
            condition=newer_record_condition
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("MEMBER_CURRENT upsert completed")


def reconcile_country_tables(
    spark,
    accepted_changes_df,
    country_mapping
):
    """
    Reconcile changed members against country tables.

    First remove outdated country assignments.
    Then upsert each member into the correct table.
    """

    # 1. Remove old country assignments
    for country_code, table_name in country_mapping.items():

        target = DeltaTable.forName(
            spark,
            f"skypoints.{table_name}"
        )

        (
            target.alias("target")
            .merge(
                accepted_changes_df.alias("source"),
                "target.member_id = source.member_id"
            )
            .whenMatchedDelete(
                condition="""
                    target.country <> source.country
                """
            )
            .execute()
        )

    print("Previous country assignments reconciled")

    # 2. Insert/update members into correct country tables
    for country_code, table_name in country_mapping.items():

        country_df = accepted_changes_df.filter(
            F.col("country") == country_code
        )

        target = DeltaTable.forName(
            spark,
            f"skypoints.{table_name}"
        )

        (
            target.alias("target")
            .merge(
                country_df.alias("source"),
                "target.member_id = source.member_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(
            f"Country routing completed: "
            f"{country_code} -> {table_name}"
        )


def process_member_batch(
    spark,
    incoming_df,
    country_mapping
):
    """
    Complete Deliverable 3 processing workflow.

    1. Identify latest record per member in the batch.
    2. Upsert latest records into MEMBER_CURRENT.
    3. Identify accepted current records for changed members.
    4. Reconcile country-specific target tables.
    """

    # Step 1: Deduplicate incoming records
    latest_batch_df = get_latest_member_records(
        incoming_df
    )

    invalid_country_df = latest_batch_df.filter(
    F.col("country").isNull()
    | (~F.col("country").isin(*country_mapping.keys()))
    )

    if invalid_country_df.limit(1).count() > 0:
        raise ValueError(
            "Unrecognised or missing country code detected"
        )

    # Step 2: Update canonical member table
    upsert_member_current(
        spark,
        latest_batch_df
    )

    # Step 3: Identify the members changed in this batch
    changed_member_ids = (
        latest_batch_df
        .select("member_id")
        .distinct()
    )

    # Step 4: Retrieve the accepted current version
    current_df = spark.table(
        "skypoints.member_current"
    )

    accepted_changes_df = current_df.join(
        changed_member_ids,
        on="member_id",
        how="inner"
    )

    # Step 5: Route and reconcile country tables
    reconcile_country_tables(
        spark,
        accepted_changes_df,
        country_mapping
    )

    print("Member batch processing completed")

    return accepted_changes_df