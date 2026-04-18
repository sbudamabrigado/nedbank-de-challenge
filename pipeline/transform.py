"""
Silver layer: Clean and conform Bronze tables into validated Silver Delta tables.

Input paths (Bronze layer output — read these, do not modify):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Output paths (your pipeline must create these directories):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Requirements:
  - Deduplicate records within each table on natural keys
    (account_id, transaction_id, customer_id respectively).
  - Standardise data types (e.g. parse date strings to DATE, cast amounts to
    DECIMAL(18,2), normalise currency variants to "ZAR").
  - Apply DQ flagging to transactions:
      - Set dq_flag = NULL for clean records.
      - Set dq_flag to the appropriate issue code for flagged records.
      - Valid codes: ORPHANED_ACCOUNT, DUPLICATE_DEDUPED, TYPE_MISMATCH,
        DATE_FORMAT, CURRENCY_VARIANT, NULL_REQUIRED.
  - At Stage 2, load DQ rules from config/dq_rules.yaml rather than hardcoding.
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.

See output_schema_spec.md §8 for the full list of DQ flag values and their
definitions.
"""


def run_transformation():
    #!/usr/bin/env python
    # coding: utf-8

    # Below code imports all the libraries that will be used.
    import yaml, os
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import ( 
        col, length, lower,lit, to_date, to_timestamp,
        when, array, array_union, size
    )
    from pyspark.sql.types import DecimalType, StringType, IntegerType
    from delta import configure_spark_with_delta_pip

    #   1. Load pipeline_config.yaml to get input/output paths.

    config_path = os.environ.get("PIPELINE_CONFIG", "/data/config/pipeline_config.yaml")

    with open(config_path) as f:
           config = yaml.safe_load(f)

    input_accounts_path = config['output']['bronze_path'] + "/accounts"
    input_transactions_path =config['output']['bronze_path'] + "/transactions"
    input_customers_path = config['output']['bronze_path'] + "/customers"
    output_path = config['output']['silver_path']
    app_name = config['spark']['app_name']
    master_cores = config['spark']['master']

    #   2. Initialise (or reuse) SparkSession.

    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None

    builder = SparkSession.builder \
        .appName(app_name) \
        .master(master_cores) \
        .config("spark.default.parallelism", "2") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.executor.memory", "1g") \
        .config("spark.driver.memory", "512m") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")  \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1")

    spark = builder.getOrCreate()


    #   3. Read each Bronze table.
        
    accounts_df = spark.read.format("delta").load(input_accounts_path)
    transactions_df = spark.read.format("delta").load(input_transactions_path)
    customers_df = spark.read.format("delta").load(input_customers_path)

    #  Deduplicate tables 

    accounts_df = accounts_df.dropDuplicates(["account_id"])
    transactions_df = transactions_df.dropDuplicates(["transaction_id"])
    customers_df = customers_df.dropDuplicates(["customer_id"])


    #   4. Type-cast, and standardise each table.

    # Transform customers_df

    customers_df = customers_df.na.fill({"gender": "UNKNOWN"})

    customers_df = customers_df.withColumn("dob", to_timestamp("dob").cast("date"))
    customers_df = customers_df.select(
        col("dob"),
        col("customer_id").cast("string"),
        col("id_number").cast("string"),
        col("first_name").cast("string"),
        col("last_name").cast("string"),
        col("gender").cast("string"),
        col("province").cast("string"),
        col("income_band").cast("string"),
        col("segment").cast("string"),
        col("risk_score").cast("int"),
        col("kyc_status").cast("string"),
        col("product_flags").cast("string"),
        col("ingestion_timestamp")
    )

    # Transform accounts_df

    dim_customers_ids = customers_df.select(
        col("customer_id")
    )

    accounts_df = accounts_df.join(dim_customers_ids, 
               accounts_df.customer_ref == dim_customers_ids.customer_id
            )

    accounts_df = accounts_df.select(
        col("account_id").cast("string"),
        col("customer_ref").cast("string"),
        col("account_type").cast("string"),
        col("account_status").cast("string"),
        col("open_date").cast("string"),
        col("product_tier").cast("string"),
        col("mobile_number").cast("string"),
        col("digital_channel").cast("string"),
        col("credit_limit").cast(DecimalType(15, 2)),
        col("current_balance").cast(DecimalType(15, 2)),
        col("last_activity_date").cast("string"),
        col("ingestion_timestamp")
    )

    # Apply DQ flagging to the transactions table.

    # Prepare reference dataset for orphan check
    dim_accounts_ids = accounts_df.select(
        col("account_id").alias("accounts_df_account_id")
    )

    transactions_df = transactions_df.join(
        dim_accounts_ids,
        transactions_df.account_id == dim_accounts_ids.accounts_df_account_id,
        "left"
    )

    valid_transaction_types = ["DEBIT","CREDIT","FEE","REVERSAL"]
    valid_channels = ["POS","APP","ATM","EFT","USSD","INTERNAL"]

    null_condition = (
        col("transaction_id").isNull() |
        col("account_id").isNull() |
        col("transaction_date").isNull() |
        col("amount").isNull() |
        col("transaction_type").isNull() |
        col("currency").isNull() |
        col("channel").isNull()
    )

    type_mismatch_condition = (
        col("amount").cast("decimal(18,2)").isNull() |
        to_date(col("transaction_date"), "yyyy-MM-dd").isNull() |
        (~col("transaction_type").isin(valid_transaction_types)) |
        (~col("channel").isin(valid_channels))
    )

    transactions_df = transactions_df.withColumn(
        "dq_flag",
        when(null_condition, "NULL_REQUIRED")
        .when(type_mismatch_condition, "TYPE_MISMATCH")
        .when(lower(col("currency")) != "zar", "CURRENCY_VARIANT")
        .when(to_date(col("transaction_date"), "yyyy-MM-dd").isNull(), "DATE_FORMAT")
        .when(col("accounts_df_account_id").isNull(), "ORPHANED_ACCOUNT")
        .otherwise(None)
    )

    # End of DQ flagging.


    # Transform transactions_df

    transactions_df = transactions_df.withColumn("currency", lit("ZAR"))
    transactions_df = transactions_df.withColumn("transaction_date", to_timestamp("transaction_date").cast("date"))

    if "merchant_subcategory" in transactions_df.columns:
         transactions_df = transactions_df.select(
            col("transaction_id").cast("string"),
            col("account_id").cast("string"),
            col("transaction_date"),
            col("transaction_time").cast("string"),
            col("transaction_type").cast("string"),
            col("merchant_category").cast("string"),
            col("merchant_subcategory").cast("string"),
            col("amount").cast(DecimalType(15, 2)),
            col("currency").cast("string"),
            col("channel").cast("string"),
            col("location.province").cast("string").alias("province"),
            col("location.city").cast("string").alias("location.city"),
            col("location.coordinates").cast("string").alias("location.coordinates"),
            col("metadata.device_id").cast("string").alias("metadata.device_id"),
            col("metadata.session_id").cast("string").alias("metadata.session_id"),
            col("metadata.retry_flag").cast("boolean").alias("metadata.retry_flag"),
            col("ingestion_timestamp"),
            col("dq_flag")
        )
    else:
        transactions_df = transactions_df.withColumn("merchant_subcategory", lit(None))
        transactions_df = transactions_df.select(
            col("transaction_id").cast("string"),
            col("account_id").cast("string"),
            col("transaction_date"),
            col("transaction_time").cast("string"),
            col("transaction_type").cast("string"),
            col("merchant_category").cast("string"),
            col("merchant_subcategory").cast("string"),
            col("amount").cast(DecimalType(15, 2)),
            col("currency").cast("string"),
            col("channel").cast("string"),
            col("location.province").cast("string").alias("province"),
            col("location.city").cast("string").alias("location.city"),
            col("location.coordinates").cast("string").alias("location.coordinates"),
            col("metadata.device_id").cast("string").alias("metadata.device_id"),
            col("metadata.session_id").cast("string").alias("metadata.session_id"),
            col("metadata.retry_flag").cast("boolean").alias("metadata.retry_flag"),
            col("ingestion_timestamp"),
            col("dq_flag")
        )

    #   6. Write cleaned tables to silver/.

    accounts_output_path = output_path + "/accounts"
    transactions_output_path = output_path + "/transactions"
    customers_output_path = output_path + "/customers"

    accounts_df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(accounts_output_path)

    customers_df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(customers_output_path)

    transactions_df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(transactions_output_path)

    pass


