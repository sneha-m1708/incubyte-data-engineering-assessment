
def create_country_tables(spark, country_mapping):

    database_name = "skypoints"

    # Standard schema for every country table
    country_table_schema = '''
        member_name STRING,
        member_id STRING,
        enrollment_date DATE,
        last_flight_date DATE,
        tier_code STRING,
        agent_name STRING,
        state STRING,
        country STRING,
        post_code INT,
        dob DATE,
        active_member STRING,
        age INT,
        stale_member BOOLEAN,
        source_file_name STRING,
        source_file_date DATE,
        ingestion_timestamp TIMESTAMP,
        batch_id STRING
    '''

    for country_code, table_name in country_mapping.items():

        # Validate table name before using it in SQL
        if not table_name.replace("_", "").isalnum():
            raise ValueError(f"Invalid table name: {table_name}")

        ddl = f'''CREATE TABLE IF NOT EXISTS {database_name}.{table_name} ({country_table_schema}) USING DELTA '''

        spark.sql(ddl)

        print(
            f"Created or verified table: "
            f"{database_name}.{table_name}"
        )
