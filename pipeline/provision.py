"""
Gold layer: Join and aggregate Silver tables into the scored output schema.

Input paths (Silver layer output — read these, do not modify):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Output paths (your pipeline must create these directories):
  /data/output/gold/fact_transactions/     — 15 fields (see output_schema_spec.md §2)
  /data/output/gold/dim_accounts/          — 11 fields (see output_schema_spec.md §3)
  /data/output/gold/dim_customers/         — 9 fields  (see output_schema_spec.md §4)

Requirements:
  - Generate surrogate keys (_sk fields) that are unique, non-null, and stable
    across pipeline re-runs on the same input data. Use row_number() with a
    stable ORDER BY on the natural key, or sha2(natural_key, 256) cast to BIGINT.
  - Resolve all foreign key relationships:
      fact_transactions.account_sk  → dim_accounts.account_sk
      fact_transactions.customer_sk → dim_customers.customer_sk
      dim_accounts.customer_id      → dim_customers.customer_id
  - Rename accounts.customer_ref → dim_accounts.customer_id at this layer.
  - Derive dim_customers.age_band from dob (do not copy dob directly).
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.
  - At Stage 2, also write /data/output/dq_report.json summarising DQ outcomes.

See output_schema_spec.md for the complete field-by-field specification.
"""


def run_provisioning():
    
    #!/usr/bin/env python
    # coding: utf-8

    # Below code imports all the libraries that will be used.
    import yaml, os
    from pyspark.sql import SparkSession
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, col, floor, datediff, when, to_timestamp, concat, lit
    from delta import configure_spark_with_delta_pip

    #   1. Load pipeline_config.yaml to get input/output paths.

    config_path = os.environ.get("PIPELINE_CONFIG", "/data/config/pipeline_config.yaml")

    with open(config_path) as f:
           config = yaml.safe_load(f)

    input_accounts_path = config['output']['silver_path'] + "/accounts"
    input_transactions_path =config['output']['silver_path'] + "/transactions"
    input_customers_path = config['output']['silver_path'] + "/customers"
    output_path = config['output']['gold_path']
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


    #   3. Read Silver tables.

    accounts_df = spark.read.format("delta").load(input_accounts_path)
    transactions_df = spark.read.format("delta").load(input_transactions_path)
    customers_df = spark.read.format("delta").load(input_customers_path)

    #   4. Build dim_customers with surrogate keys and derived age_band.

    customers_df = customers_df.withColumn(
        "age",
        floor(datediff(col("ingestion_timestamp"), col("dob")) / 365.25)
    )

    customers_df = customers_df.withColumn(
        "age_band",
        when(col("age") >= 65, "65+")
        .when(col("age") >= 56, "56-65")
        .when(col("age") >= 46, "46-55")
        .when(col("age") >= 36, "36-45")
        .when(col("age") >= 26, "26-35")
        .when(col("age") >= 18, "18-25")
        .otherwise(None)
    )

    window_spec = Window.orderBy("customer_id") 

    customers_df = customers_df.withColumn("customer_sk", row_number().over(window_spec))
    customers_df = customers_df.select(
        col("customer_sk"),
        col("customer_id"),
        col("gender"),
        col("province"),
        col("income_band"),
        col("segment"),
        col("risk_score"),
        col("kyc_status"),
        col("age_band")
    )

    #   5. Build dim_accounts with surrogate keys; rename customer_ref → customer_id.
        
    window_spec = Window.orderBy(col("account_id"))

    accounts_df = accounts_df.withColumn(
       "account_sk",
       row_number().over(window_spec)
    )
    accounts_df = accounts_df.select(
        col("account_sk"),
       col("account_id"),
       col("customer_ref").alias("customer_id"),
       col("account_type"),
       col("account_status"),
       col("open_date"),
       col("product_tier"),
       col("digital_channel"),
       col("credit_limit"),
       col("current_balance"),
       col("last_activity_date")
    )

    #   6. Build fact_transactions, resolving account_sk and customer_sk via joins.

    transactions_df = transactions_df.withColumn(
        "transaction_timestamp",
        to_timestamp(
            concat(col("transaction_date"), lit(" "), col("transaction_time")),
            "yyyy-MM-dd HH:mm:ss"
        )
    )

    accounts_join = accounts_df.select(col("customer_id"),col("account_sk"),col("account_id").alias("accnt_id"))
    customers_join = customers_df.select(col("customer_sk"),col("customer_id").alias("dim_customers_customer_id"))

    transactions_df = transactions_df.join(accounts_join,
                       transactions_df.account_id == accounts_join.accnt_id ,
                       "left")

    transactions_df = transactions_df.join(customers_join,
                       transactions_df.customer_id == customers_join.dim_customers_customer_id ,
                       "left")

    transactions_df = transactions_df.drop("accnt_id","dim_customers_customer_id","customer_id")

    window_spec = Window.orderBy("transaction_id") 

    transactions_df = transactions_df.withColumn("transaction_sk", row_number().over(window_spec))


    transactions_df = transactions_df.select(
        col("transaction_sk"),
        col("transaction_id"),
        col("account_sk"),
        col("customer_sk"),
        col("transaction_date"),
        col("transaction_timestamp"),
        col("transaction_type"),
        col("merchant_category"),
        col("merchant_subcategory"),
        col("amount"),
        col("currency"),
        col("channel"),
        col("province"),
        col("dq_flag"),
        col("ingestion_timestamp")
    )

    #   7. Write all three Gold tables as Delta Parquet.

    accounts_output_path = output_path + "/dim_accounts"
    transactions_output_path = output_path + "/fact_transactions"
    customers_output_path = output_path + "/dim_customers"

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
