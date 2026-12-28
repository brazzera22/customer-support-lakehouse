# Customer Support Ticket Data Lakehouse (End-to-End ETL Pipeline)

Proyek portofolio **Data Engineering** yang mengimplementasikan arsitektur **Data Lakehouse** dengan metode ETL dari dataset `customer_support_tickets.csv` hingga visualisasi KPI di **Grafana**.

## Arsitektur Pipeline

`CSV (Raw)` → `PySpark (ETL & Cleaning)` → `Apache Iceberg (Silver Layer)` → `ClickHouse OLAP (Gold Layer)` → `Grafana (Dashboard & Monitoring)`

## Dashboard Preview (Grafana)

![Customer Support Lakehouse Dashboard](images/dashboard_grafana.png)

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
├── images/
│   └── dashboard_grafana.png # Screenshot dashboard Grafana
├── scripts/
│   ├── 01_etl_iceberg.py     # Extract CSV, cleaning multiline/escape, load ke Iceberg
│   └── 02_load_clickhouse.py # Agregasi KPI dari Iceberg ke ClickHouse OLAP
├── docker-compose.yml        # Orkestrasi Spark+Iceberg, ClickHouse, dan Grafana
├── .env                      # Konfigurasi environment (tidak di-commit)
└── .gitignore
```

## Ringkasan Hasil Data (8.469 Tiket)

| Ticket Status             |   Total   |
| :------------------------ | :-------: |
| Pending Customer Response |   2,881   |
| Open                      |   2,819   |
| Closed                    |   2,769   |
| **Total**                 | **8,469** |

## Cara Menjalankan Proyek

1. **Clone repository & siapkan `.env`:**

   ```bash
   git clone [https://github.com/brazzera22/customer-support-lakehouse.git](https://github.com/brazzera22/customer-support-lakehouse.git)
   cd customer-support-lakehouse
   ```

   Letakkan file `customer_support_tickets.csv` di dalam folder `data/raw/`.

2. **Jalankan Docker Compose:**

   ```bash
   docker compose up -d
   ```

3. **Jalankan ETL PySpark → Apache Iceberg:**

   ```bash
   docker exec -it lakehouse-spark spark-submit /opt/spark-scripts/01_etl_iceberg.py
   ```

4. **Load Data ke ClickHouse OLAP:**

   ```bash
   docker exec -it lakehouse-spark spark-submit /opt/spark-scripts/02_load_clickhouse.py
   ```

5. **Buka Grafana Dashboard:**
   Akses `http://localhost:3000` (default login: `admin` / `admin`), tambahkan data source ClickHouse (`clickhouse:9000`, database `support_analytics`), dan buat panel KPI.
