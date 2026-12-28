# Customer Support Ticket Data Lakehouse (End-to-End ETL Pipeline)

Proyek portofolio **Data Engineering** yang mengimplementasikan arsitektur **Data Lakehouse** dengan metode ETL dari dataset `customer_support_tickets.csv` hingga visualisasi KPI di **Grafana**.

## Arsitektur Pipeline

`CSV (Raw)` → `PySpark (ETL & Cleaning)` → `Apache Iceberg (Silver Layer)` → `ClickHouse OLAP (Gold Layer)` → `Grafana (Dashboard & Monitoring)`

## Tech Stack

- **Processing Engine:** Apache Spark (PySpark)
- **Lakehouse Table Format:** Apache Iceberg (ACID transactions & Hadoop catalog)
- **OLAP Database:** ClickHouse (`MergeTree`)
- **Visualization:** Grafana OSS (`grafana-clickhouse-datasource`)
- **Infrastructure:** Docker & Docker Compose (WSL 2 Ubuntu)

## Struktur Folder

```text
customer-support-lakehouse/
├── data/
│   ├── raw/                  # Dataset customer_support_tickets.csv (lokal, diabaikan oleh .gitignore)
│   └── warehouse/            # Tabel Apache Iceberg (lokal)
├── scripts/
│   ├── 01_etl_iceberg.py     # Extract CSV, cleaning multiline/escape, load ke Iceberg
│   └── 02_load_clickhouse.py # Agregasi KPI dari Iceberg ke ClickHouse OLAP
├── docker-compose.yml        # Orkestrasi Spark+Iceberg, ClickHouse, dan Grafana
├── .env                      # Konfigurasi environment (tidak di-commit)
└── .gitignore
```

Ringkasan Hasil Data (8.469 Tiket)Ticket StatusTotalPending Customer Response2,881Open2,819Closed2,769Total8,469Cara Menjalankan ProyekClone repository & siapkan .env:Bashgit clone [https://github.com/brazzera22/customer-support-lakehouse.git](https://github.com/brazzera22/customer-support-lakehouse.git)
cd customer-support-lakehouse
Letakkan file customer_support_tickets.csv di dalam folder data/raw/.Jalankan Docker Compose:Bashdocker compose up -d
Jalankan ETL PySpark → Apache Iceberg:Bashdocker exec -it lakehouse-spark spark-submit /opt/spark-scripts/01_etl_iceberg.py
Load Data ke ClickHouse OLAP:Bashdocker exec -it lakehouse-spark spark-submit /opt/spark-scripts/02_load_clickhouse.py
Buka Grafana Dashboard:Akses http://localhost:3000 (default login: admin / admin), tambahkan data source ClickHouse (clickhouse:9000, database support_analytics), dan buat panel KPI.
