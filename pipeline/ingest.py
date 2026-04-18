"""
Bronze layer: Ingest raw source data into Delta Parquet tables.

Input paths (read-only mounts — do not write here):
  /data/input/accounts.csv
  /data/input/transactions.jsonl
  /data/input/customers.csv

Output paths (your pipeline must create these directories):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Requirements:
  - Preserve source data as-is; do not transform at this layer.
  - Add an `ingestion_timestamp` column (TIMESTAMP) recording when each
    record entered the Bronze layer. Use a consistent timestamp for the
    entire ingestion run (not per-row).
  - Write each table as a Delta Parquet table (not plain Parquet).
  - Read paths from config/pipeline_config.yaml — do not hardcode paths.
  - All paths are absolute inside the container (e.g. /data/input/accounts.csv).

Spark configuration tip:
  Run Spark in local[2] mode to stay within the 2-vCPU resource constraint.
  Configure Delta Lake using the builder pattern shown in the base image docs.
"""


def run_ingestion():
    #!/usr/bin/env python
    # coding: utf-8


    # Below code imports all the libraries that will be used.
    import yaml, os
    from datetime import datetime
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import lit
    from delta import configure_spark_with_delta_pip

    # Below code gets the ingestion paths and spark variables

    #   1. Load pipeline_config.yaml to get input/output paths.
    config_path = os.environ.get("PIPELINE_CONFIG", "/data/config/pipeline_config.yaml")

    with open(config_path) as f:
           config = yaml.safe_load(f)

    accounts_path = config['input']['accounts_path']
    transactions_path = config['input']['transactions_path']
    customers_path = config['input']['customers_path']
    output_path = config['output']['bronze_path']
    app_name = config['spark']['app_name']
    master_cores = config['spark']['master']

    #   2. Initialise a SparkSession with Delta Lake support (local[2]).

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



    # Read in the files into seprate data frames.
    accounts_df = spark.read.option("encoding", "UTF-8").csv(accounts_path, header=True, inferSchema=True)
    customers_df = spark.read.option("encoding", "UTF-8").csv(customers_path, header=True, inferSchema=True)
    transactions_df = spark.read.json(transactions_path, multiLine=False)

    # Add timestamp to column.
    load_date = datetime.now()

    accounts_df = accounts_df.withColumn("ingestion_timestamp", lit(load_date))
    transactions_df = transactions_df.withColumn("ingestion_timestamp", lit(load_date))
    customers_df = customers_df.withColumn("ingestion_timestamp", lit(load_date))

    # Set output paths 

    accounts_output_path = output_path + "/accounts"
    transactions_output_path = output_path + "/transactions"
    customers_output_path = output_path + "/customers"

    # Ingest data
    # write to bronze/customers/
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
