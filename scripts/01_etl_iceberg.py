import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, when

def create_spark_session():
    return (
        SparkSession.builder
        .appName("CustomerSupportLakehouseETL")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "local")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-data/warehouse")
        .getOrCreate()
    )

def run_etl():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw_path = os.getenv("DATA_PATH", "/opt/spark-data/raw/customer_support_tickets.csv")
    print(f"[EXTRACT] Reading CSV from {raw_path}...")
    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(raw_path)
    )

    print("[TRANSFORM] Cleaning and standardizing columns...")
    for c in df_raw.columns:
        df_raw = df_raw.withColumnRenamed(c, c.strip().lower().replace(" ", "_"))

    df_clean = (
        df_raw
        .dropDuplicates(["ticket_id"])
        .withColumn("ticket_status", trim(col("ticket_status")))
        .withColumn("ticket_priority", trim(col("ticket_priority")))
        .withColumn("is_resolved", when(lower(col("ticket_status")) == "closed", 1).otherwise(0))
    )

    print("[LOAD] Writing to Apache Iceberg table: local.support.tickets_silver...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.support")
    df_clean.writeTo("local.support.tickets_silver").createOrReplace()

    print("[DONE] ETL completed successfully!")
    spark.sql("SELECT ticket_status, COUNT(*) as total FROM local.support.tickets_silver GROUP BY ticket_status").show()
    spark.stop()

if __name__ == "__main__":
    run_etl()