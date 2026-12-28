import os
import urllib.request
import json
from pyspark.sql import SparkSession

def create_spark_session():
    return (
        SparkSession.builder
        .appName("LoadIcebergToClickHouse")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "local")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-data/warehouse")
        .getOrCreate()
    )

def ch_query(query, data=None):
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port = os.getenv("CLICKHOUSE_PORT", "8123")
    user = os.getenv("CLICKHOUSE_USER", "admin")
    password = os.getenv("CLICKHOUSE_PASSWORD", "adminpassword")
    url = f"http://{host}:{port}/?user={user}&password={password}"
    
    body = (data if data else query).encode("utf-8")
    if data:
        url += f"&query={urllib.parse.quote(query)}"
    req = urllib.request.Request(url, data=body, method="POST")
    with urllib.request.urlopen(req) as resp:
        return resp.read().decode("utf-8")

def run_load():
    import urllib.parse
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("[READ] Reading from Iceberg table local.support.tickets_silver...")
    df = spark.sql("""
        SELECT 
            COALESCE(ticket_status, 'Unknown') AS ticket_status,
            COALESCE(ticket_priority, 'Unknown') AS ticket_priority,
            COALESCE(ticket_channel, 'Unknown') AS ticket_channel,
            COALESCE(ticket_type, 'Unknown') AS ticket_type,
            COUNT(*) AS total_tickets,
            SUM(is_resolved) AS resolved_tickets,
            AVG(customer_satisfaction_rating) AS avg_csat
        FROM local.support.tickets_silver
        GROUP BY ticket_status, ticket_priority, ticket_channel, ticket_type
    """)

    rows = [json.dumps(r.asDict()) for r in df.collect()]
    payload = "\n".join(rows)

    print("[CLICKHOUSE] Creating table support_analytics.tickets_gold...")
    db = os.getenv("CLICKHOUSE_DB", "support_analytics")
    ch_query(f"""
        CREATE TABLE IF NOT EXISTS {db}.tickets_gold (
            ticket_status String,
            ticket_priority String,
            ticket_channel String,
            ticket_type String,
            total_tickets UInt32,
            resolved_tickets UInt32,
            avg_csat Nullable(Float64)
        ) ENGINE = MergeTree()
        ORDER BY (ticket_status, ticket_priority, ticket_channel, ticket_type)
    """)
    ch_query(f"TRUNCATE TABLE {db}.tickets_gold")

    print(f"[CLICKHOUSE] Inserting {len(rows)} aggregated rows...")
    ch_query(f"INSERT INTO {db}.tickets_gold FORMAT JSONEachRow", data=payload)

    print("[DONE] Load to ClickHouse completed!")
    print(ch_query(f"SELECT ticket_status, sum(total_tickets) AS total FROM {db}.tickets_gold GROUP BY ticket_status FORMAT PrettyCompact"))
    spark.stop()

if __name__ == "__main__":
    run_load()